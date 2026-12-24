"""Deterministic DuckDB-backed selection, ordering, Parquet v2 + ZSTD writing, and materialization."""

from __future__ import annotations

import contextlib
import json
import os
import platform
import time
from collections.abc import Sequence
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa

from ltseq_datasets import __version__
from ltseq_datasets.errors import (
    CorruptedCacheError,
    ManifestError,
    VerificationError,
)
from ltseq_datasets.fetch import FetchResult, fetch_source
from ltseq_datasets.manifest import (
    DatasetManifest,
    OrderingSpec,
    PhysicalLayoutSpec,
    ProfileSpec,
    SelectionSpec,
    SourceFileSpec,
    VariantSpec,
    resolve_manifest,
)
from ltseq_datasets.readers import (
    source_select_sql,
    sql_quote_ident,
    sql_quote_str,
    validate_required_columns_sql,
)
from ltseq_datasets.verify import (
    VariantVerificationResult,
    verify_original_and_ordered_membership,
    verify_variant_file,
)

_TIE_FILE_COL = "__ltseq_ds_source_file_index"
_TIE_ROW_COL = "__ltseq_ds_source_row_index"
_GLOBAL_RID_COL = "__ltseq_ds_global_row_index"


def tool_versions() -> dict[str, str]:
    return {
        "catalog_package": __version__,
        "python": platform.python_version(),
        "duckdb": duckdb.__version__,
        "pyarrow": pa.__version__,
    }


def _memory_ceiling_bytes() -> int | None:
    """Best-effort detection of cgroup/host memory ceiling for DuckDB spill sizing."""
    candidates: list[int] = []
    for path in ("/sys/fs/cgroup/memory.max", "/sys/fs/cgroup/memory/memory.limit_in_bytes"):
        with contextlib.suppress(OSError, ValueError):
            raw = Path(path).read_text(encoding="utf-8").strip()
            if raw != "max":
                val = int(raw)
                if val < (1 << 62):
                    candidates.append(val)
    with contextlib.suppress(OSError, ValueError, AttributeError):
        candidates.append(os.sysconf("SC_PAGE_SIZE") * os.sysconf("SC_PHYS_PAGES"))
    return min(candidates) if candidates else None


def _connect_duckdb(
    *,
    spill_dir: Path | None = None,
    mem_limit: str | None = None,
) -> duckdb.DuckDBPyConnection:
    """Open a DuckDB connection configured for deterministic Parquet writes and disk spilling."""
    config: dict[str, str] = {"preserve_insertion_order": "true"}
    if spill_dir is not None:
        spill_dir.mkdir(parents=True, exist_ok=True)
        config["temp_directory"] = str(spill_dir)
    if mem_limit:
        config["memory_limit"] = mem_limit
    else:
        ceiling = _memory_ceiling_bytes()
        if ceiling is not None:
            limit_mb = max(1, int(ceiling * 0.6 / (1024**2)))
            config["memory_limit"] = f"{limit_mb}MB"
    return duckdb.connect(config=config)


def _parquet_copy_options(layout: PhysicalLayoutSpec, row_group_size: int) -> str:
    """Build DuckDB ``COPY ... TO (...)`` options matching ``PhysicalLayoutSpec``."""
    parquet_version = "V2" if layout.version.startswith("2") else "V1"
    opts = [
        "FORMAT PARQUET",
        f"PARQUET_VERSION {parquet_version}",
        f"COMPRESSION {layout.compression.upper()}",
        f"ROW_GROUP_SIZE {row_group_size}",
    ]
    if layout.compression_level is not None and layout.compression.lower() not in (
        "none",
        "uncompressed",
    ):
        opts.append(f"COMPRESSION_LEVEL {layout.compression_level}")
    return ", ".join(opts)


def _union_tagged_sql(
    source_queries: Sequence[str],
    columns: Sequence[str],
) -> str:
    """Build a DuckDB ``UNION ALL`` query tagging every row with source file/row indices."""
    col_list = ", ".join(sql_quote_ident(c) for c in columns)
    parts = [
        (
            f"SELECT {col_list}, "
            f"CAST({file_idx} AS INTEGER) AS {_TIE_FILE_COL}, "
            f"row_number() OVER () - 1 AS {_TIE_ROW_COL} "
            f"FROM ({query}) AS _src_{file_idx}"
        )
        for file_idx, query in enumerate(source_queries)
    ]
    return " UNION ALL ".join(parts)


def _build_variant_sql(
    con: duckdb.DuckDBPyConnection,
    source_queries: Sequence[str],
    columns: Sequence[str],
    selection: SelectionSpec,
    ordering: OrderingSpec,
) -> str:
    """Build the final deterministic DuckDB ``SELECT`` query for a variant."""
    union_sql = _union_tagged_sql(source_queries, columns)
    col_list = ", ".join(sql_quote_ident(c) for c in columns)

    if selection.strategy == "full":
        selected_sql = union_sql
    elif selection.strategy == "uniform_stride":
        assert selection.target_rows is not None
        target = selection.target_rows
        total_rows_res = con.sql(f"SELECT count(*) FROM ({union_sql}) AS _u").fetchall()
        total_rows = int(total_rows_res[0][0]) if total_rows_res else 0
        if target >= total_rows:
            selected_sql = union_sql
        else:
            selected_sql = (
                f"SELECT {col_list}, {_TIE_FILE_COL}, {_TIE_ROW_COL} "
                "FROM ("
                f"SELECT {col_list}, {_TIE_FILE_COL}, {_TIE_ROW_COL}, "
                f"row_number() OVER (ORDER BY {_TIE_FILE_COL} ASC, {_TIE_ROW_COL} ASC) - 1 "
                f"AS {_GLOBAL_RID_COL} "
                f"FROM ({union_sql}) AS _u"
                ") AS _numbered "
                f"INNER JOIN ("
                f"SELECT (i * {total_rows}) // {target} AS {_GLOBAL_RID_COL} "
                f"FROM range({target}) AS _r(i)"
                f") AS _pick USING ({_GLOBAL_RID_COL})"
            )
    else:
        raise ManifestError(f"Unsupported selection strategy {selection.strategy!r}")

    if ordering.mode == "sorted":
        order_terms = [
            f"{sql_quote_ident(k.column)} {'ASC' if k.direction == 'asc' else 'DESC'} NULLS LAST"
            for k in ordering.keys
        ]
    else:
        order_terms = []
    order_terms.append(f"{_TIE_FILE_COL} ASC")
    order_terms.append(f"{_TIE_ROW_COL} ASC")
    order_clause = ", ".join(order_terms)
    return f"SELECT {col_list} FROM ({selected_sql}) AS _sel ORDER BY {order_clause}"


def materialize_variant_with_duckdb(
    sources_and_paths: Sequence[tuple[SourceFileSpec, Path]],
    selection: SelectionSpec,
    ordering: OrderingSpec,
    layout: PhysicalLayoutSpec,
    row_group_size: int,
    dest: Path,
    *,
    spill_dir: Path | None = None,
    mem_limit: str | None = None,
) -> None:
    """Convert, sample, sort, and atomically write a canonical Parquet file via DuckDB."""
    if not sources_and_paths:
        raise ValueError("sources_and_paths must not be empty")

    dest.parent.mkdir(parents=True, exist_ok=True)
    part = dest.with_name(f"{dest.name}.part.{os.getpid()}")
    con = _connect_duckdb(spill_dir=spill_dir, mem_limit=mem_limit)
    try:
        source_queries = [source_select_sql(src, path) for src, path in sources_and_paths]
        for (src, _), query in zip(sources_and_paths, source_queries, strict=True):
            validate_required_columns_sql(con, src, query)
        columns = [
            desc[0]
            for desc in con.execute(
                f"SELECT * FROM ({source_queries[0]}) AS _s LIMIT 0"
            ).description
        ]
        variant_sql = _build_variant_sql(con, source_queries, columns, selection, ordering)
        copy_opts = _parquet_copy_options(layout, row_group_size)
        con.execute(f"COPY ({variant_sql}) TO {sql_quote_str(str(part))} ({copy_opts})")
        os.replace(part, dest)
    except duckdb.Error as exc:
        with contextlib.suppress(OSError):
            part.unlink(missing_ok=True)
        raise VerificationError(
            f"DuckDB failed to materialize variant at {dest}: {exc}",
            details={"path": str(dest), "error": str(exc)},
        ) from exc
    except Exception:
        with contextlib.suppress(OSError):
            part.unlink(missing_ok=True)
        raise
    finally:
        con.close()


def default_cache_dir() -> Path:
    env = os.environ.get("LTSEQ_DATASETS_CACHE_DIR")
    if env:
        return Path(env)
    xdg = os.environ.get("XDG_CACHE_HOME")
    base = Path(xdg) if xdg else Path.home() / ".cache"
    return base / "ltseq-benchmark-datasets"


def prepared_variant_path(
    cache_dir: Path,
    manifest: DatasetManifest,
    manifest_digest: str,
    profile_name: str,
    variant: VariantSpec,
) -> Path:
    return (
        cache_dir
        / "prepared"
        / manifest.snapshot_id
        / manifest.dataset_id
        / manifest_digest[:16]
        / profile_name
        / variant.name
        / variant.filename
    )


def receipt_path(
    cache_dir: Path,
    manifest: DatasetManifest,
    manifest_digest: str,
    profile_name: str,
) -> Path:
    return (
        cache_dir
        / "receipts"
        / manifest.snapshot_id
        / manifest.dataset_id
        / manifest_digest[:16]
        / f"{profile_name}.json"
    )


def select_indices(total_rows: int, selection: SelectionSpec) -> pa.Array | None:
    """Return row indices selected by ``selection``, or ``None`` for ``full``."""
    if selection.strategy == "full":
        return None
    if selection.strategy == "uniform_stride":
        assert selection.target_rows is not None
        target = selection.target_rows
        if target >= total_rows:
            return None
        return pa.array(
            [(i * total_rows) // target for i in range(target)],
            type=pa.int64(),
        )
    raise ManifestError(f"Unsupported selection strategy {selection.strategy!r}")


def build_variant_table(
    raw_tables: Sequence[pa.Table],
    selection: SelectionSpec,
    ordering: OrderingSpec,
) -> pa.Table:
    """Apply deterministic selection and ordering to Arrow tables via DuckDB.

    Preserves the exact input column schema (drops internal tie-breaker columns).
    """
    if not raw_tables:
        raise ValueError("raw_tables must not be empty")

    original_schema = raw_tables[0].schema
    columns = original_schema.names
    con = _connect_duckdb()
    try:
        queries: list[str] = []
        for idx, tbl in enumerate(raw_tables):
            view_name = f"_ltseq_in_{idx}"
            con.register(view_name, tbl)
            queries.append(f"SELECT * FROM {view_name}")
        sql = _build_variant_sql(con, queries, columns, selection, ordering)
        out = con.sql(sql).to_arrow_table()
        return out.cast(original_schema)
    finally:
        con.close()


def write_canonical_parquet(
    table: pa.Table,
    dest: Path,
    layout: PhysicalLayoutSpec,
    row_group_size: int,
    *,
    spill_dir: Path | None = None,
    mem_limit: str | None = None,
) -> None:
    """Atomically write an Arrow table as canonical Parquet v2 + ZSTD via DuckDB."""
    dest.parent.mkdir(parents=True, exist_ok=True)
    part = dest.with_name(f"{dest.name}.part.{os.getpid()}")
    con = _connect_duckdb(spill_dir=spill_dir, mem_limit=mem_limit)
    try:
        con.register("_ltseq_write_tbl", table)
        copy_opts = _parquet_copy_options(layout, row_group_size)
        con.execute(
            f"COPY (SELECT * FROM _ltseq_write_tbl) TO {sql_quote_str(str(part))} ({copy_opts})"
        )
        os.replace(part, dest)
    except Exception:
        with contextlib.suppress(OSError):
            part.unlink(missing_ok=True)
        raise
    finally:
        con.close()


def _get_profile(manifest: DatasetManifest, profile_name: str) -> ProfileSpec:
    profile = manifest.profiles.get(profile_name)
    if profile is None:
        available = ", ".join(sorted(manifest.profiles.keys()))
        raise ManifestError(
            f"Unknown profile {profile_name!r} for {manifest.dataset_id}@{manifest.snapshot_id} "
            f"(available: {available})",
            details={"profile": profile_name, "available_profiles": sorted(manifest.profiles)},
        )
    return profile


def _write_receipt(path: Path, report: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f"{path.name}.part.{os.getpid()}")
    tmp.write_text(json.dumps(report, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    os.replace(tmp, path)


def _check_existing_prepared(
    cache_dir: Path,
    manifest: DatasetManifest,
    manifest_digest: str,
    profile_name: str,
    profile: ProfileSpec,
) -> tuple[dict[str, VariantVerificationResult], dict[str, Path]]:
    """Verify any already-cached prepared variant files.

    Raises :class:`CorruptedCacheError` if an existing prepared file is corrupt
    or mismatches its manifest digests (never silently rebuilds over corruption).
    """
    verified: dict[str, VariantVerificationResult] = {}
    missing_paths: dict[str, Path] = {}
    for vname, variant in profile.variants.items():
        vpath = prepared_variant_path(cache_dir, manifest, manifest_digest, profile_name, variant)
        if vpath.exists():
            res = verify_variant_file(
                vpath,
                variant,
                manifest.schema,
                is_cached_replay=True,
            )
            verified[vname] = res
        else:
            missing_paths[vname] = vpath
    return verified, missing_paths


def verify_profile(
    manifest: DatasetManifest,
    manifest_digest: str,
    profile_name: str,
    cache_dir: Path,
) -> dict[str, Any]:
    """Verify all cached prepared variant files for a profile."""
    profile = _get_profile(manifest, profile_name)
    t0 = time.perf_counter()
    results: dict[str, VariantVerificationResult] = {}
    for vname, variant in profile.variants.items():
        vpath = prepared_variant_path(cache_dir, manifest, manifest_digest, profile_name, variant)
        results[vname] = verify_variant_file(
            vpath,
            variant,
            manifest.schema,
            is_cached_replay=True,
        )
    if "original" in results and "ordered" in results:
        verify_original_and_ordered_membership(results["original"], results["ordered"])
    verify_seconds = time.perf_counter() - t0
    return {
        "status": "ok",
        "suppress_comparison": False,
        "reason_code": None,
        "catalog": {
            "snapshot_id": manifest.snapshot_id,
            "dataset_id": manifest.dataset_id,
            "manifest_digest": manifest_digest,
            "profile": profile_name,
        },
        "tool_versions": tool_versions(),
        "timing_seconds": {"verify_prepared": round(verify_seconds, 6)},
        "variants": {k: v.to_dict() for k, v in results.items()},
    }


def prepare_profile(
    manifest: DatasetManifest,
    manifest_digest: str,
    profile_name: str,
    cache_dir: Path,
    *,
    offline: bool = False,
    timeout_seconds: float = 60.0,
    mem_limit: str | None = None,
) -> dict[str, Any]:
    """Fetch (if needed), convert/sort via DuckDB, and verify all variants of a profile."""
    profile = _get_profile(manifest, profile_name)
    t_total_start = time.perf_counter()

    timings: dict[str, float] = {
        "fetch": 0.0,
        "verify_raw": 0.0,
        "prepare_original": 0.0,
        "prepare_ordered": 0.0,
        "verify_prepared": 0.0,
    }
    fetch_results: list[FetchResult] = []
    t_check = time.perf_counter()
    verified_variants, missing_paths = _check_existing_prepared(
        cache_dir, manifest, manifest_digest, profile_name, profile
    )
    timings["verify_prepared"] += time.perf_counter() - t_check

    all_replayed = len(missing_paths) == 0
    if not all_replayed:
        for src in manifest.sources:
            fres = fetch_source(src, cache_dir, offline=offline, timeout_seconds=timeout_seconds)
            fetch_results.append(fres)
            timings["fetch"] += fres.fetch_seconds
            timings["verify_raw"] += fres.verify_seconds

        sources_and_paths = [
            (src, fres.path) for src, fres in zip(manifest.sources, fetch_results, strict=True)
        ]
        spill_dir = cache_dir / ".duckdb_spill"

        for vname, vpath in missing_paths.items():
            variant = profile.variants[vname]
            t_prep = time.perf_counter()
            materialize_variant_with_duckdb(
                sources_and_paths,
                profile.selection,
                variant.ordering,
                manifest.physical_layout,
                profile.row_group_size,
                vpath,
                spill_dir=spill_dir,
                mem_limit=mem_limit,
            )
            elapsed = time.perf_counter() - t_prep
            timing_key = f"prepare_{vname}"
            timings[timing_key] = timings.get(timing_key, 0.0) + elapsed

        t_verify = time.perf_counter()
        for vname in missing_paths:
            variant = profile.variants[vname]
            vpath = missing_paths[vname]
            verified_variants[vname] = verify_variant_file(
                vpath,
                variant,
                manifest.schema,
                is_cached_replay=False,
            )
        timings["verify_prepared"] += time.perf_counter() - t_verify

    if "original" in verified_variants and "ordered" in verified_variants:
        verify_original_and_ordered_membership(
            verified_variants["original"], verified_variants["ordered"]
        )

    total_seconds = time.perf_counter() - t_total_start
    timings["total_preparation"] = total_seconds
    rounded_timings = {k: round(v, 6) for k, v in timings.items()}

    report: dict[str, Any] = {
        "status": "ok",
        "suppress_comparison": False,
        "reason_code": None,
        "catalog": {
            "snapshot_id": manifest.snapshot_id,
            "dataset_id": manifest.dataset_id,
            "manifest_digest": manifest_digest,
            "profile": profile_name,
        },
        "offline": offline,
        "replayed_from_prepared_cache": all_replayed,
        "tool_versions": tool_versions(),
        "timing_seconds": rounded_timings,
        "sources": [fr.to_dict() for fr in fetch_results],
        "variants": {k: v.to_dict() for k, v in verified_variants.items()},
    }
    _write_receipt(receipt_path(cache_dir, manifest, manifest_digest, profile_name), report)
    return report


def materialize(
    catalog_root: Path,
    snapshot_id: str,
    dataset_id: str,
    profile_name: str,
    cache_dir: Path | None = None,
    *,
    offline: bool = False,
    expected_manifest_digest: str | None = None,
    timeout_seconds: float = 60.0,
    mem_limit: str | None = None,
) -> dict[str, Any]:
    """High-level entry point for consumers such as ``Lychee-Technology/ltseq#599``."""
    manifest, digest, _ = resolve_manifest(
        catalog_root,
        snapshot_id,
        dataset_id,
        expected_manifest_digest=expected_manifest_digest,
    )
    resolved_cache = cache_dir if cache_dir is not None else default_cache_dir()
    return prepare_profile(
        manifest,
        digest,
        profile_name,
        resolved_cache,
        offline=offline,
        timeout_seconds=timeout_seconds,
        mem_limit=mem_limit,
    )


__all__ = [
    "CorruptedCacheError",
    "build_variant_table",
    "default_cache_dir",
    "materialize",
    "materialize_variant_with_duckdb",
    "prepare_profile",
    "prepared_variant_path",
    "receipt_path",
    "select_indices",
    "tool_versions",
    "verify_profile",
    "write_canonical_parquet",
]
