"""Offline tests for GH Archive NDJSON-gz and Wikimedia Pageviews gz source readers."""

from __future__ import annotations

import gzip
import http.server
import json
import threading
from pathlib import Path

import pytest

from ltseq_datasets import (
    GH_ARCHIVE_SCHEMA,
    WIKIMEDIA_PAGEVIEWS_SCHEMA,
    ManifestError,
    OrderingSpec,
    PhysicalLayoutSpec,
    SelectionSpec,
    SortKeySpec,
    SourceFileSpec,
    VerificationError,
    build_variant_table,
    canonical_manifest_digest,
    compute_boundary_stats,
    compute_row_multiset_digest,
    compute_row_order_digest,
    materialize,
    read_source_table,
    sha256_file,
    tool_versions,
    verify_parquet_order,
    write_canonical_parquet,
)


def _gh_line(
    ev_id: str,
    ev_type: str,
    actor_id: int,
    actor_login: str,
    repo_id: int,
    repo_name: str,
    created_at: str,
    org: dict | None = None,
    public: bool = True,
) -> bytes:
    obj: dict = {
        "id": ev_id,
        "type": ev_type,
        "actor": {"id": actor_id, "login": actor_login},
        "repo": {"id": repo_id, "name": repo_name},
        "payload": {"commits": [{"author": {"email": "secret@example.com"}}]},
        "public": public,
        "created_at": created_at,
    }
    if org is not None:
        obj["org"] = org
    return (json.dumps(obj) + "\n").encode("utf-8")


def test_gh_archive_reader_schema_nulls_and_omits_payload(tmp_path: Path) -> None:
    p = tmp_path / "sample.json.gz"
    content = b"".join(
        [
            _gh_line(
                "100",
                "PushEvent",
                42,
                "alice",
                1,
                "org/repo-a",
                "2024-01-15T12:00:01Z",
                org={"id": 900, "login": "org"},
            ),
            _gh_line(
                "101",
                "WatchEvent",
                7,
                "bob",
                2,
                "bob/repo-b",
                "2024-01-15T12:00:02Z",
                org=None,
            ),
        ]
    )
    p.write_bytes(gzip.compress(content))
    spec = SourceFileSpec(
        source_id="gh_test",
        filename="sample.json.gz",
        url="http://127.0.0.1/sample.json.gz",
        revision="rev-1",
        size_bytes=p.stat().st_size,
        sha256="0" * 64,
        format="gh_archive_ndjson_gz",
        source_timestamp="2024-01-15T12:00:00Z",
    )
    tbl = read_source_table(spec, p)
    assert tbl.schema == GH_ARCHIVE_SCHEMA
    assert "payload" not in tbl.schema.names
    assert tbl.num_rows == 2
    assert tbl["org_id"].to_pylist() == [900, None]
    assert tbl["org_login"].to_pylist() == ["org", None]
    assert str(tbl["created_at"][0].as_py()) == "2024-01-15 12:00:01"


def test_gh_archive_reader_rejects_malformed_json(tmp_path: Path) -> None:
    p = tmp_path / "bad.json.gz"
    p.write_bytes(gzip.compress(b"{not valid json\n"))
    spec = SourceFileSpec(
        source_id="gh_bad",
        filename="bad.json.gz",
        url="http://127.0.0.1/bad.json.gz",
        revision="rev-1",
        size_bytes=p.stat().st_size,
        sha256="0" * 64,
        format="gh_archive_ndjson_gz",
    )
    with pytest.raises(VerificationError):
        read_source_table(spec, p)


def test_wikimedia_pageviews_reader_utf8_and_timestamp(tmp_path: Path) -> None:
    p = tmp_path / "pageviews.gz"
    lines = (
        "en Python_(programming_language) 420 0\n"
        "ja 東京 150 0\n"
        "en.m Main_Page 9000 0\n"
        "de Über_alles 150 0\n"
    ).encode()
    p.write_bytes(gzip.compress(lines))
    spec = SourceFileSpec(
        source_id="wm_test",
        filename="pageviews.gz",
        url="http://127.0.0.1/pageviews.gz",
        revision="rev-1",
        size_bytes=p.stat().st_size,
        sha256="0" * 64,
        format="wikimedia_pageviews_gz",
        source_timestamp="2024-01-15T12:00:00Z",
    )
    tbl = read_source_table(spec, p)
    assert tbl.schema == WIKIMEDIA_PAGEVIEWS_SCHEMA
    assert tbl.num_rows == 4
    assert tbl["page_title"].to_pylist()[1] == "東京"
    assert tbl["page_title"].to_pylist()[3] == "Über_alles"
    assert all(str(ts) == "2024-01-15 12:00:00" for ts in tbl["hour_ts"].to_pylist())

    # Mixed DESC/ASC order check
    ordered = build_variant_table(
        [tbl],
        SelectionSpec("full", None, "all rows"),
        OrderingSpec(
            "sorted",
            (
                SortKeySpec("count_views", "desc"),
                SortKeySpec("domain_code", "asc"),
                SortKeySpec("page_title", "asc"),
            ),
            "nulls_last",
            "source_file_index_asc,source_row_index_asc",
        ),
    )
    assert ordered["page_title"].to_pylist() == [
        "Main_Page",
        "Python_(programming_language)",
        "Über_alles",
        "東京",
    ]
    out = tmp_path / "ordered.parquet"
    write_canonical_parquet(
        ordered,
        out,
        PhysicalLayoutSpec("parquet", "2.6", "2.0", "zstd", 3, True, True, True),
        row_group_size=2,
    )
    assert verify_parquet_order(
        out,
        [
            SortKeySpec("count_views", "desc"),
            SortKeySpec("domain_code", "asc"),
            SortKeySpec("page_title", "asc"),
        ],
    ).passed


def test_wikimedia_requires_source_timestamp_and_rejects_bad_line(tmp_path: Path) -> None:
    with pytest.raises(ManifestError):
        SourceFileSpec.from_dict(
            {
                "source_id": "wm_missing_ts",
                "filename": "pv.gz",
                "url": "http://127.0.0.1/pv.gz",
                "revision": "rev-1",
                "size_bytes": 10,
                "sha256": "0" * 64,
                "format": "wikimedia_pageviews_gz",
            },
            0,
        )

    bad = tmp_path / "bad_pv.gz"
    bad.write_bytes(gzip.compress(b"en only_three_fields 10\n"))
    spec = SourceFileSpec(
        source_id="wm_bad",
        filename="bad_pv.gz",
        url="http://127.0.0.1/bad_pv.gz",
        revision="rev-1",
        size_bytes=bad.stat().st_size,
        sha256="0" * 64,
        format="wikimedia_pageviews_gz",
        source_timestamp="2024-01-15T12:00:00Z",
    )
    with pytest.raises(VerificationError):
        read_source_table(spec, bad)


def test_materialize_and_offline_replay_non_parquet_source(tmp_path: Path) -> None:
    gz_bytes = gzip.compress(
        b"".join(
            [
                _gh_line("3", "PushEvent", 2, "bob", 10, "o/r1", "2024-01-15T12:00:03Z"),
                _gh_line("1", "WatchEvent", 1, "alice", 11, "o/r2", "2024-01-15T12:00:01Z"),
                _gh_line(
                    "2",
                    "CreateEvent",
                    1,
                    "alice",
                    11,
                    "o/r2",
                    "2024-01-15T12:00:02Z",
                    org={"id": 5, "login": "o"},
                ),
            ]
        )
    )
    raw_path = tmp_path / "gh.json.gz"
    raw_path.write_bytes(gz_bytes)
    raw_sha, raw_size = sha256_file(raw_path)

    class _H(http.server.BaseHTTPRequestHandler):
        def do_GET(self) -> None:  # noqa: N802
            self.send_response(200)
            self.send_header("Content-Length", str(len(gz_bytes)))
            self.end_headers()
            self.wfile.write(gz_bytes)

        def log_message(self, format: str, *args) -> None:  # noqa: A002
            return

    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _H)
    port = server.server_address[1]
    t = threading.Thread(target=server.serve_forever, daemon=True)
    t.start()
    try:
        spec = SourceFileSpec(
            source_id="gh_s0",
            filename="gh.json.gz",
            url=f"http://127.0.0.1:{port}/gh.json.gz",
            revision="rev-1",
            size_bytes=raw_size,
            sha256=raw_sha,
            format="gh_archive_ndjson_gz",
            source_timestamp="2024-01-15T12:00:00Z",
        )
        tbl = read_source_table(spec, raw_path)
        layout = PhysicalLayoutSpec("parquet", "2.6", "2.0", "zstd", 3, True, True, True)
        sort_keys = (SortKeySpec("actor_id", "asc"), SortKeySpec("created_at", "asc"))
        sel = SelectionSpec("full", None, "all rows")
        build_dir = tmp_path / "b"
        variants = {}
        out_schema = None
        for vname, ord_spec in (
            (
                "original",
                OrderingSpec(
                    "source", (), "nulls_last", "source_file_index_asc,source_row_index_asc"
                ),
            ),
            (
                "ordered",
                OrderingSpec(
                    "sorted", sort_keys, "nulls_last", "source_file_index_asc,source_row_index_asc"
                ),
            ),
        ):
            import pyarrow.parquet as pq

            dest = build_dir / f"{vname}.parquet"
            vt = build_variant_table([tbl], sel, ord_spec)
            write_canonical_parquet(vt, dest, layout, row_group_size=2)
            pf = pq.ParquetFile(dest)
            if out_schema is None:
                out_schema = pf.schema_arrow
            fsha, fsize = sha256_file(dest)
            variants[vname] = {
                "filename": f"{vname}.parquet",
                "ordering": {
                    "mode": ord_spec.mode,
                    "keys": [{"column": k.column, "direction": k.direction} for k in ord_spec.keys],
                    "null_order": ord_spec.null_order,
                    "tie_breaker": ord_spec.tie_breaker,
                },
                "row_count": pf.metadata.num_rows,
                "row_groups": pf.num_row_groups,
                "size_bytes": fsize,
                "file_sha256": fsha,
                "row_order_digest": compute_row_order_digest(dest),
                "row_multiset_digest": compute_row_multiset_digest(dest),
                "boundary_stats": compute_boundary_stats(dest, "actor_id").to_dict(),
            }

        cat_root = tmp_path / "cat"
        snap_dir = cat_root / "manifests" / "snapshots" / "v0.1.0"
        snap_dir.mkdir(parents=True)
        manifest = {
            "manifest_version": 1,
            "snapshot_id": "v0.1.0",
            "dataset_id": "gh_local",
            "title": "GH Local",
            "description": "Local GH Archive test fixture.",
            "category": "public_real",
            "provenance": {
                "publisher": "Test",
                "source_page_url": f"http://127.0.0.1:{port}",
                "license_name": "MIT",
                "terms_url": f"http://127.0.0.1:{port}",
                "attribution": "Test.",
                "disclaimer": None,
                "redistribution_allowed": True,
                "access_mode": "anonymous_https",
                "retrieved_at": "2026-12-24T00:00:00Z",
            },
            "sources": [
                {
                    "source_id": spec.source_id,
                    "filename": spec.filename,
                    "url": spec.url,
                    "revision": spec.revision,
                    "size_bytes": spec.size_bytes,
                    "sha256": spec.sha256,
                    "format": spec.format,
                    "source_timestamp": spec.source_timestamp,
                    "etag": None,
                    "last_modified": None,
                }
            ],
            "schema": [
                {"name": f.name, "arrow_type": str(f.type), "nullable": f.nullable}
                for f in (out_schema or tbl.schema)
            ],
            "physical_layout": {
                "format": "parquet",
                "version": "2.6",
                "data_page_version": "2.0",
                "compression": "zstd",
                "compression_level": 3,
                "use_dictionary": True,
                "write_statistics": True,
                "store_schema": True,
            },
            "profiles": {
                "small": {
                    "description": "Small fixture.",
                    "row_group_size": 2,
                    "selection": {"strategy": "full", "target_rows": None, "formula": "all rows"},
                    "variants": variants,
                }
            },
            "tool_versions": tool_versions(),
        }
        digest = canonical_manifest_digest(manifest)
        (snap_dir / "gh_local.json").write_text(json.dumps(manifest), encoding="utf-8")
        (snap_dir / "snapshot.json").write_text(
            json.dumps(
                {
                    "manifest_version": 1,
                    "snapshot_id": "v0.1.0",
                    "created_at": "2026-12-24T00:00:00Z",
                    "datasets": [
                        {
                            "dataset_id": "gh_local",
                            "manifest_file": "gh_local.json",
                            "manifest_digest": digest,
                        }
                    ],
                }
            ),
            encoding="utf-8",
        )

        cache_dir = tmp_path / "cache"
        on = materialize(
            cat_root,
            "v0.1.0",
            "gh_local",
            "small",
            cache_dir=cache_dir,
            offline=False,
            expected_manifest_digest=digest,
        )
        off = materialize(
            cat_root,
            "v0.1.0",
            "gh_local",
            "small",
            cache_dir=cache_dir,
            offline=True,
            expected_manifest_digest=digest,
        )
        assert on["status"] == "ok" and off["status"] == "ok"
        assert off["replayed_from_prepared_cache"] is True
        assert off["timing_seconds"]["fetch"] == 0.0
        assert off["timing_seconds"]["verify_prepared"] > 0.0
        assert (
            on["variants"]["ordered"]["row_multiset_digest"]
            == on["variants"]["original"]["row_multiset_digest"]
        )
    finally:
        server.shutdown()
        server.server_close()
        t.join(timeout=5)
