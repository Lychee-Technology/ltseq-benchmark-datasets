"""Shared offline fixtures for ltseq-benchmark-datasets (pure DuckDB, zero pyarrow)."""

from __future__ import annotations

import http.server
import json
import threading
from pathlib import Path
from typing import Any

import duckdb
import pytest

from ltseq_datasets import (
    OrderingSpec,
    PhysicalLayoutSpec,
    SelectionSpec,
    SortKeySpec,
    SourceFileSpec,
    canonical_manifest_digest,
    compute_boundary_stats,
    compute_row_multiset_digest,
    compute_row_order_digest,
    materialize_variant_with_duckdb,
    read_parquet_metadata,
    sha256_file,
    tool_versions,
)


def write_sample_parquet(dest: Path) -> Path:
    """Create a deterministic Parquet file exercising NULLs, floats (-0.0/NaN), strings, and ties."""
    con = duckdb.connect()
    try:
        con.execute(
            f"""
            COPY (
                SELECT * FROM (VALUES
                    (2::BIGINT, 20::BIGINT, 1.5::DOUBLE, 'b'::VARCHAR),
                    (1::BIGINT, 10::BIGINT, -0.0::DOUBLE, 'a'::VARCHAR),
                    (NULL::BIGINT, 5::BIGINT, CAST('nan' AS DOUBLE), 'x'::VARCHAR),
                    (2::BIGINT, 20::BIGINT, 1.5::DOUBLE, 'b'::VARCHAR),
                    (1::BIGINT, 10::BIGINT, 0.0::DOUBLE, 'a'::VARCHAR),
                    (1::BIGINT, 30::BIGINT, NULL::DOUBLE, 'c'::VARCHAR),
                    (NULL::BIGINT, 15::BIGINT, 2.5::DOUBLE, NULL::VARCHAR),
                    (3::BIGINT, 40::BIGINT, 3.0::DOUBLE, 'd'::VARCHAR),
                    (2::BIGINT, 20::BIGINT, 1.5::DOUBLE, 'b'::VARCHAR),
                    (1::BIGINT, 10::BIGINT, 0.0::DOUBLE, 'a'::VARCHAR),
                    (3::BIGINT, 40::BIGINT, CAST('nan' AS DOUBLE), 'e'::VARCHAR),
                    (2::BIGINT, NULL::BIGINT, 4.0::DOUBLE, 'f'::VARCHAR)
                ) AS t(grp, ts, val, label)
            ) TO '{dest}' (FORMAT PARQUET, PARQUET_VERSION V2, COMPRESSION ZSTD, ROW_GROUP_SIZE 4)
            """
        )
    finally:
        con.close()
    return dest


class _FixtureHandler(http.server.BaseHTTPRequestHandler):
    routes: dict[str, tuple[int, bytes]] = {}

    def do_GET(self) -> None:  # noqa: N802
        entry = self.routes.get(self.path)
        if entry is None:
            self.send_response(404)
            self.end_headers()
            return
        code, body = entry
        self.send_response(code)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Content-Type", "application/octet-stream")
        self.end_headers()
        if code == 200:
            self.wfile.write(body)

    def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
        return


@pytest.fixture(autouse=True)
def _isolate_user_home(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """Prevent tests from reading a developer's real ~/.config/ltseq-benchmark-datasets/config.json."""
    fake_home = tmp_path / "_isolated_home"
    fake_home.mkdir(exist_ok=True)
    monkeypatch.setenv("HOME", str(fake_home))
    monkeypatch.setattr(Path, "home", lambda: fake_home)
    return fake_home


@pytest.fixture()
def sample_parquet_bytes(tmp_path: Path) -> bytes:
    src = write_sample_parquet(tmp_path / "fixture_src.parquet")
    return src.read_bytes()


@pytest.fixture()
def local_server(sample_parquet_bytes: bytes):
    """Serve exact bytes, mutated bytes, and HTTP 503 locally with zero external network."""
    mutated = bytearray(sample_parquet_bytes)
    mutated[len(mutated) // 2] ^= 0xFF

    routes = {
        "/good.parquet": (200, sample_parquet_bytes),
        "/changed.parquet": (200, bytes(mutated)),
        "/unavailable.parquet": (503, b"service unavailable"),
    }
    handler = type("_BoundHandler", (_FixtureHandler,), {"routes": routes})
    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), handler)
    port = server.server_address[1]
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{port}", sample_parquet_bytes, bytes(mutated)
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)


@pytest.fixture()
def synthetic_catalog(tmp_path: Path, local_server):
    """Build a complete local catalog repo under ``tmp_path/catalog`` pointing at ``local_server``."""
    base_url, raw_bytes, _ = local_server
    catalog_root = tmp_path / "catalog"
    snap_dir = catalog_root / "manifests" / "snapshots" / "v0.2.0"
    snap_dir.mkdir(parents=True)

    raw_file = tmp_path / "raw_for_manifest.parquet"
    raw_file.write_bytes(raw_bytes)
    raw_sha, raw_size = sha256_file(raw_file)
    src_spec = SourceFileSpec(
        source_id="fixture_src",
        filename="fixture.parquet",
        url=f"{base_url}/good.parquet",
        revision="rev-1",
        size_bytes=raw_size,
        sha256=raw_sha,
        format="parquet",
    )

    layout = PhysicalLayoutSpec(
        format="parquet",
        version="2.6",
        data_page_version="2.0",
        compression="zstd",
        compression_level=3,
        use_dictionary=True,
        write_statistics=True,
        store_schema=True,
    )
    sort_keys = (SortKeySpec("grp", "asc"), SortKeySpec("ts", "asc"))
    source_ord = OrderingSpec(
        "source", (), "nulls_last", "source_file_index_asc,source_row_index_asc"
    )
    sorted_ord = OrderingSpec(
        "sorted", sort_keys, "nulls_last", "source_file_index_asc,source_row_index_asc"
    )
    selection = SelectionSpec("full", None, "all rows in source order")

    build_dir = tmp_path / "manifest_build"
    variants: dict[str, dict[str, Any]] = {}
    variant_bytes: dict[str, bytes] = {}
    out_schema = None
    for vname, ordering in (("original", source_ord), ("ordered", sorted_ord)):
        filename = f"fixture_{vname}.parquet"
        dest = build_dir / vname / filename
        materialize_variant_with_duckdb(
            [(src_spec, raw_file)], selection, ordering, layout, 4, dest
        )
        variant_bytes[filename] = dest.read_bytes()
        fsha, fsize = sha256_file(dest)
        num_rows, num_rgs, _, schema = read_parquet_metadata(dest)
        if out_schema is None:
            out_schema = schema
        variants[vname] = {
            "filename": filename,
            "release_asset_url": f"{base_url}/releases/v0.2.0/{filename}",
            "ordering": {
                "mode": ordering.mode,
                "keys": [{"column": k.column, "direction": k.direction} for k in ordering.keys],
                "null_order": ordering.null_order,
                "tie_breaker": ordering.tie_breaker,
            },
            "row_count": num_rows,
            "row_groups": num_rgs,
            "size_bytes": fsize,
            "file_sha256": fsha,
            "row_order_digest": compute_row_order_digest(dest),
            "row_multiset_digest": compute_row_multiset_digest(dest),
            "boundary_stats": compute_boundary_stats(dest, "grp").to_dict(),
        }

    manifest_dict: dict[str, Any] = {
        "manifest_version": 1,
        "snapshot_id": "v0.2.0",
        "dataset_id": "fixture_events",
        "title": "Fixture Events",
        "description": "Local HTTP fixture dataset for offline integration tests.",
        "category": "public_real",
        "provenance": {
            "publisher": "Local Test Fixture",
            "source_page_url": base_url,
            "license_name": "MIT",
            "terms_url": base_url,
            "attribution": "Test fixture only.",
            "disclaimer": None,
            "redistribution_allowed": True,
            "access_mode": "anonymous_https",
            "retrieved_at": "2026-12-24T00:00:00Z",
        },
        "sources": [
            {
                "source_id": src_spec.source_id,
                "filename": src_spec.filename,
                "url": src_spec.url,
                "revision": src_spec.revision,
                "size_bytes": src_spec.size_bytes,
                "sha256": src_spec.sha256,
                "format": src_spec.format,
                "etag": None,
                "last_modified": None,
            }
        ],
        "schema": [
            {"name": c.name, "arrow_type": c.arrow_type, "nullable": c.nullable}
            for c in (out_schema or ())
        ],
        "physical_layout": {
            "format": layout.format,
            "version": layout.version,
            "data_page_version": layout.data_page_version,
            "compression": layout.compression,
            "compression_level": layout.compression_level,
            "use_dictionary": layout.use_dictionary,
            "write_statistics": layout.write_statistics,
            "store_schema": layout.store_schema,
        },
        "profiles": {
            "small": {
                "description": "Full fixture table in 4-row groups.",
                "tier": "D",
                "distribution": "release_asset",
                "row_group_size": 4,
                "selection": {
                    "strategy": selection.strategy,
                    "target_rows": selection.target_rows,
                    "formula": selection.formula,
                },
                "variants": variants,
            }
        },
        "tool_versions": tool_versions(),
    }

    digest = canonical_manifest_digest(manifest_dict)
    (snap_dir / "fixture_events.json").write_text(
        json.dumps(manifest_dict, indent=2) + "\n", encoding="utf-8"
    )
    (snap_dir / "snapshot.json").write_text(
        json.dumps(
            {
                "manifest_version": 1,
                "snapshot_id": "v0.2.0",
                "created_at": "2026-12-24T00:00:00Z",
                "datasets": [
                    {
                        "dataset_id": "fixture_events",
                        "manifest_file": "fixture_events.json",
                        "manifest_digest": digest,
                    }
                ],
            },
            indent=2,
        )
        + "\n",
        encoding="utf-8",
    )

    return catalog_root, manifest_dict, digest, base_url
