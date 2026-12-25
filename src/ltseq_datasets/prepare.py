"""Deterministic DuckDB-backed selection, ordering, Parquet v2 + ZSTD writing, and materialization."""

from __future__ import annotations

import contextlib
import dataclasses
import json
import os
import platform
import time
from collections.abc import Sequence
from pathlib import Path
from typing import Any

import duckdb

from ltseq_datasets import __version__
from ltseq_datasets.config import DEFAULT_MEM_LIMIT, VALID_VERIFY_MODES, CatalogConfig
from ltseq_datasets.errors import (
    CacheMissingOfflineError,
    CorruptedCacheError,
    ManifestError,
    VerificationError,
)
from ltseq_datasets.fetch import FetchResult, ReleaseFetchResult, fetch_release_asset, fetch_source
from ltseq_datasets.hashing import open_duckdb_spill_con
from ltseq_datasets.manifest import (
    AnonymizationSpec,
    DatasetManifest,
    OrderingSpec,
    PhysicalLayoutSpec,
    ProfileSpec,
    SelectionSpec,
    SourceFileSpec,
    VariantSpec,
    resolve_manifest,
    validate_config_against_catalog,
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
    }


def _connect_duckdb(
    *,
    spill_dir: Path | None = None,
    mem_limit: str | None = None,
    database: Path | str = ":memory:",
) -> duckdb.DuckDBPyConnection:
    """Open a DuckDB connection configured for deterministic Parquet writes and disk spilling."""
    return open_duckdb_spill_con(spill_dir=spill_dir, mem_limit=mem_limit, database=database)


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


def _tagged_source_queries(
    source_queries: Sequence[str],
    columns: Sequence[str],
) -> list[str]:
    """Return per-file SQL queries tagging every row with source file/row indices."""
    col_list = ", ".join(sql_quote_ident(c) for c in columns)
    return [
        (
            f"SELECT {col_list}, "
            f"CAST({file_idx} AS INTEGER) AS {_TIE_FILE_COL}, "
            f"row_number() OVER () - 1 AS {_TIE_ROW_COL} "
            f"FROM ({query}) AS _src_{file_idx}"
        )
        for file_idx, query in enumerate(source_queries)
    ]


def _union_tagged_sql(
    source_queries: Sequence[str],
    columns: Sequence[str],
) -> str:
    """Build a DuckDB ``UNION ALL`` query tagging every row with source file/row indices."""
    return " UNION ALL ".join(_tagged_source_queries(source_queries, columns))


def _stage_queries_sequentially(
    con: duckdb.DuckDBPyConnection,
    part_queries: Sequence[str],
    columns: Sequence[str],
    table_name: str = "_ltseq_ds_staged",
) -> str:
    """Materialize tagged per-file queries into a staging table one file at a time.

    Avoids running N concurrent ``row_number() OVER ()`` window operators across an
    N-way ``UNION ALL`` in RAM before the final ``ORDER BY`` can spill to disk.
    """
    col_list = ", ".join(sql_quote_ident(c) for c in columns)
    for idx, query in enumerate(part_queries):
        if idx == 0:
            con.execute(f"CREATE OR REPLACE TABLE {table_name} AS {query}")
        else:
            con.execute(f"INSERT INTO {table_name} {query}")
    return f"SELECT {col_list}, {_TIE_FILE_COL}, {_TIE_ROW_COL} FROM {table_name}"


def _apply_anonymization_sql(
    union_sql: str,
    columns: Sequence[str],
    anonymization: AnonymizationSpec,
) -> str:
    """Apply deterministic Option 1A pseudonymization across the full unioned stream.

    Runs prior to profile selection (``full`` / ``uniform_stride``) so surrogate
    IDs and tokens are globally consistent across all source files and profiles.
    Preserves ``event_type``, ``public``, and real ``created_at`` verbatim.
    """
    if anonymization.method != "gh_archive_pseudonymize_v1":
        raise ManifestError(f"Unsupported anonymization method {anonymization.method!r}")

    salt = sql_quote_str(anonymization.salt)
    col_expr_map = {
        "id": "__s_id AS id",
        "actor_id": "__s_actor_id AS actor_id",
        "actor_login": (
            f"'actor_' || substr(sha256({salt} || ':al:' || CAST(__s_actor_id AS VARCHAR)), 1, 12) "
            "AS actor_login"
        ),
        "repo_id": "__s_repo_id AS repo_id",
        "repo_name": (
            f"'owner_' || substr(sha256({salt} || ':ro_tok:' || CAST(__s_owner_id AS VARCHAR)), 1, 12) "
            f"|| '/repo_' || substr(sha256({salt} || ':rn_tok:' || CAST(__s_repo_id AS VARCHAR)), 1, 12) "
            "AS repo_name"
        ),
        "org_id": "__s_org_id AS org_id",
        "org_login": (
            "CASE WHEN __s_org_login IS NULL THEN NULL ELSE "
            f"'org_' || substr(sha256({salt} || ':ol_tok:' || CAST(__s_org_login AS VARCHAR)), 1, 12) "
            "END AS org_login"
        ),
    }
    projected = ", ".join(col_expr_map.get(c, sql_quote_ident(c)) for c in columns)
    return (
        f"SELECT {projected}, {_TIE_FILE_COL}, {_TIE_ROW_COL} "
        "FROM ("
        "SELECT *, "
        f"CAST(row_number() OVER (ORDER BY {_TIE_FILE_COL} ASC, {_TIE_ROW_COL} ASC) AS BIGINT) AS __s_id, "
        f"CAST(DENSE_RANK() OVER (ORDER BY sha256({salt} || ':a:' || CAST(actor_id AS VARCHAR))) AS BIGINT) AS __s_actor_id, "
        f"CAST(DENSE_RANK() OVER (ORDER BY sha256({salt} || ':r:' || CAST(repo_id AS VARCHAR))) AS BIGINT) AS __s_repo_id, "
        f"CAST(DENSE_RANK() OVER (ORDER BY sha256({salt} || ':ro:' || split_part(repo_name, '/', 1))) AS BIGINT) AS __s_owner_id, "
        "CASE WHEN org_id IS NULL THEN NULL ELSE "
        f"CAST(DENSE_RANK() OVER (ORDER BY CASE WHEN org_id IS NULL THEN NULL ELSE sha256({salt} || ':o:' || CAST(org_id AS VARCHAR)) END NULLS LAST) AS BIGINT) "
        "END AS __s_org_id, "
        "CASE WHEN org_login IS NULL THEN NULL ELSE "
        f"CAST(DENSE_RANK() OVER (ORDER BY CASE WHEN org_login IS NULL THEN NULL ELSE sha256({salt} || ':ol:' || org_login) END NULLS LAST) AS BIGINT) "
        "END AS __s_org_login "
        f"FROM ({union_sql}) AS _raw_union"
        ") AS _anon"
    )


def _build_variant_sql(
    con: duckdb.DuckDBPyConnection,
    source_queries: Sequence[str],
    columns: Sequence[str],
    selection: SelectionSpec,
    ordering: OrderingSpec,
    *,
    anonymization: AnonymizationSpec | None = None,
    stage_multifile: bool = False,
) -> str:
    """Build the final deterministic DuckDB ``SELECT`` query for a variant."""
    col_list = ", ".join(sql_quote_ident(c) for c in columns)

    # Zero-sort fast path: uniform_stride without anonymization pushes the
    # stride index filter into each source file independently, avoiding a global
    # full-table sort over all columns just to select target_rows rows.
    # Full + source order intentionally flows through _union_tagged_sql +
    # ORDER BY so DuckDB emits standard 2048-row DataChunks, ensuring exact
    # ROW_GROUP_SIZE boundaries and thread-count-independent bytes.
    if anonymization is None and selection.strategy == "uniform_stride":
        assert selection.target_rows is not None
        target = selection.target_rows
        counts = [
            int(con.sql(f"SELECT count(*) FROM ({query}) AS _c").fetchall()[0][0])
            for query in source_queries
        ]
        total_rows = sum(counts)
        if target < total_rows:
            slice_parts: list[str] = []
            offset = 0
            for file_idx, (query, count) in enumerate(zip(source_queries, counts, strict=True)):
                if count > 0:
                    first_i = (offset * target + total_rows - 1) // total_rows
                    if first_i < target and (first_i * total_rows) // target < offset + count:
                        slice_parts.append(
                            f"SELECT {col_list}, CAST({file_idx} AS INTEGER) AS {_TIE_FILE_COL}, "
                            f"_r.{_TIE_ROW_COL} "
                            "FROM ("
                            f"SELECT {col_list}, row_number() OVER () - 1 AS {_TIE_ROW_COL} "
                            f"FROM ({query}) AS _src_{file_idx}"
                            ") AS _r "
                            "INNER JOIN ("
                            f"SELECT ((i * {total_rows}) // {target}) - {offset} AS {_TIE_ROW_COL} "
                            f"FROM range({target}) AS _pick_r(i) "
                            f"WHERE ((i * {total_rows}) // {target}) >= {offset} "
                            f"AND ((i * {total_rows}) // {target}) < {offset + count}"
                            f") AS _pick USING ({_TIE_ROW_COL})"
                        )
                offset += count
            if stage_multifile and len(slice_parts) > 1:
                selected_sql = _stage_queries_sequentially(con, slice_parts, columns)
            elif len(slice_parts) == 1:
                selected_sql = slice_parts[0]
            else:
                selected_sql = " UNION ALL ".join(slice_parts)
        else:
            if stage_multifile and len(source_queries) > 1:
                selected_sql = _stage_queries_sequentially(
                    con, _tagged_source_queries(source_queries, columns), columns
                )
            else:
                selected_sql = _union_tagged_sql(source_queries, columns)
    else:
        if stage_multifile and len(source_queries) > 1:
            base_sql = _stage_queries_sequentially(
                con, _tagged_source_queries(source_queries, columns), columns
            )
        else:
            base_sql = _union_tagged_sql(source_queries, columns)
        if anonymization is not None:
            base_sql = _apply_anonymization_sql(base_sql, columns, anonymization)

        if selection.strategy == "full":
            selected_sql = base_sql
        elif selection.strategy == "uniform_stride":
            assert selection.target_rows is not None
            target = selection.target_rows
            total_rows_res = con.sql(f"SELECT count(*) FROM ({base_sql}) AS _u").fetchall()
            total_rows = int(total_rows_res[0][0]) if total_rows_res else 0
            if target >= total_rows:
                selected_sql = base_sql
            else:
                selected_sql = (
                    f"SELECT {col_list}, {_TIE_FILE_COL}, {_TIE_ROW_COL} "
                    "FROM ("
                    f"SELECT {col_list}, {_TIE_FILE_COL}, {_TIE_ROW_COL}, "
                    f"row_number() OVER (ORDER BY {_TIE_FILE_COL} ASC, {_TIE_ROW_COL} ASC) - 1 "
                    f"AS {_GLOBAL_RID_COL} "
                    f"FROM ({base_sql}) AS _u"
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
    anonymization: AnonymizationSpec | None = None,
    spill_dir: Path | None = None,
    mem_limit: str | None = None,
) -> None:
    """Convert, sample, sort, and atomically write a canonical Parquet file via DuckDB."""
    if not sources_and_paths:
        raise ValueError("sources_and_paths must not be empty")

    dest.parent.mkdir(parents=True, exist_ok=True)
    part = dest.with_name(f"{dest.name}.part.{os.getpid()}")
    # Restrict sequential table staging to multi-file Parquet sources: DuckDB's
    # staging table attaches null-free stats that flip read_json/read_csv columns
    # from nullable=True to REQUIRED (nullable=False), changing pinned schemas/bytes.
    stage_multifile = len(sources_and_paths) > 1 and all(
        src.format == "parquet" for src, _ in sources_and_paths
    )
    work_db_path: Path | None = None
    if stage_multifile:
        work_dir = spill_dir if spill_dir is not None else dest.parent
        work_dir.mkdir(parents=True, exist_ok=True)
        work_db_path = work_dir / f".materialize.{dest.name}.{os.getpid()}.duckdb"
    con = _connect_duckdb(
        spill_dir=spill_dir,
        mem_limit=mem_limit,
        database=work_db_path if work_db_path is not None else ":memory:",
    )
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
        variant_sql = _build_variant_sql(
            con,
            source_queries,
            columns,
            selection,
            ordering,
            anonymization=anonymization,
            stage_multifile=stage_multifile,
        )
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
        if work_db_path is not None:
            for leftover in (
                work_db_path,
                Path(f"{work_db_path}.wal"),
                Path(f"{work_db_path}.tmp"),
            ):
                with contextlib.suppress(OSError):
                    leftover.unlink(missing_ok=True)


def default_cache_dir() -> Path:
    return Path.home() / ".cache" / "ltseq-benchmark-datasets"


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


def select_indices(total_rows: int, selection: SelectionSpec) -> list[int] | None:
    """Return row indices selected by ``selection``, or ``None`` for ``full``."""
    if selection.strategy == "full":
        return None
    if selection.strategy == "uniform_stride":
        assert selection.target_rows is not None
        target = selection.target_rows
        if target >= total_rows:
            return None
        return [(i * total_rows) // target for i in range(target)]
    raise ManifestError(f"Unsupported selection strategy {selection.strategy!r}")


def write_parquet_from_sql(
    select_sql: str,
    dest: Path,
    layout: PhysicalLayoutSpec,
    row_group_size: int,
    *,
    spill_dir: Path | None = None,
    mem_limit: str | None = None,
) -> None:
    """Atomically write the result of a DuckDB SQL query as canonical Parquet v2 + ZSTD."""
    dest.parent.mkdir(parents=True, exist_ok=True)
    part = dest.with_name(f"{dest.name}.part.{os.getpid()}")
    con = _connect_duckdb(spill_dir=spill_dir, mem_limit=mem_limit)
    try:
        copy_opts = _parquet_copy_options(layout, row_group_size)
        con.execute(f"COPY ({select_sql}) TO {sql_quote_str(str(part))} ({copy_opts})")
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
    *,
    verify_mode: str = "full",
    local_file_overrides: dict[str, Path] | None = None,
    spill_dir: Path | None = None,
    mem_limit: str | None = None,
) -> tuple[dict[str, VariantVerificationResult], dict[str, Path]]:
    """Verify any already-cached (or explicitly overridden) prepared variant files.

    - Raises :class:`CorruptedCacheError` if an existing prepared file is corrupt
      or mismatches its manifest digests (never silently rebuilds over corruption).
    - Raises :class:`CacheMissingOfflineError` if an explicit local override path
      is configured for a variant but does not exist on disk.
    """
    verified: dict[str, VariantVerificationResult] = {}
    missing_paths: dict[str, Path] = {}
    overrides = local_file_overrides or {}
    for vname, variant in profile.variants.items():
        override = overrides.get(vname.lower())
        if override is not None:
            if not override.is_file():
                raise CacheMissingOfflineError(
                    f"Configured local file override missing for "
                    f"{manifest.dataset_id}/{profile_name}/{vname}: {override}",
                    details={
                        "dataset_id": manifest.dataset_id,
                        "profile": profile_name,
                        "variant": vname,
                        "configured_local_file": str(override),
                    },
                )
            verified[vname] = verify_variant_file(
                override,
                variant,
                manifest.schema,
                is_cached_replay=True,
                verify_mode=verify_mode,
                spill_dir=spill_dir,
                mem_limit=mem_limit,
            )
            continue
        vpath = prepared_variant_path(cache_dir, manifest, manifest_digest, profile_name, variant)
        if vpath.exists():
            res = verify_variant_file(
                vpath,
                variant,
                manifest.schema,
                is_cached_replay=True,
                verify_mode=verify_mode,
                spill_dir=spill_dir,
                mem_limit=mem_limit,
            )
            verified[vname] = res
        else:
            missing_paths[vname] = vpath
    return verified, missing_paths


def _normalize_and_validate_overrides(
    manifest: DatasetManifest,
    profile_name: str,
    profile: ProfileSpec,
    local_file_overrides: dict[str, Path] | None,
) -> dict[str, Path]:
    if not local_file_overrides:
        return {}
    normalized = {k.strip().lower(): v for k, v in local_file_overrides.items()}
    valid_variants = sorted(v.lower() for v in profile.variants)
    unknown = sorted(set(normalized) - set(valid_variants))
    if unknown:
        raise ManifestError(
            f"Unknown variant override(s) for {manifest.dataset_id}/{profile_name}: {unknown} "
            f"(available: {valid_variants})",
            details={
                "dataset_id": manifest.dataset_id,
                "profile": profile_name,
                "unknown_variants": unknown,
                "available_variants": valid_variants,
            },
        )
    return normalized


def verify_profile(
    manifest: DatasetManifest,
    manifest_digest: str,
    profile_name: str,
    cache_dir: Path,
    *,
    verify_mode: str = "full",
    local_file_overrides: dict[str, Path] | None = None,
    mem_limit: str | None = None,
) -> dict[str, Any]:
    """Verify all cached prepared variant files for a profile."""
    if verify_mode not in VALID_VERIFY_MODES:
        raise ManifestError(
            f"Invalid verify_mode {verify_mode!r}; expected one of {sorted(VALID_VERIFY_MODES)}"
        )
    profile = _get_profile(manifest, profile_name)
    spill_dir = cache_dir / ".duckdb_spill"
    overrides = _normalize_and_validate_overrides(
        manifest, profile_name, profile, local_file_overrides
    )
    t0 = time.perf_counter()
    results: dict[str, VariantVerificationResult] = {}
    for vname, variant in profile.variants.items():
        override = overrides.get(vname.lower())
        vpath = (
            override
            if override is not None
            else prepared_variant_path(cache_dir, manifest, manifest_digest, profile_name, variant)
        )
        results[vname] = verify_variant_file(
            vpath,
            variant,
            manifest.schema,
            is_cached_replay=True,
            verify_mode=verify_mode,
            spill_dir=spill_dir,
            mem_limit=mem_limit,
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
            "tier": profile.tier,
            "distribution": profile.distribution,
        },
        "verify_mode": verify_mode,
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
    skip_build: bool = False,
    prefer_release: bool = True,
    rebuild_from_source: bool = False,
    verify_mode: str = "full",
    local_file_overrides: dict[str, Path] | None = None,
    timeout_seconds: float = 120.0,
    mem_limit: str | None = None,
) -> dict[str, Any]:
    """Resolve a profile via local cache/override, GitHub Release asset, or DuckDB rebuild."""
    if verify_mode not in VALID_VERIFY_MODES:
        raise ManifestError(
            f"Invalid verify_mode {verify_mode!r}; expected one of {sorted(VALID_VERIFY_MODES)}"
        )
    if skip_build and rebuild_from_source:
        raise ManifestError(
            "skip_build and rebuild_from_source cannot both be True",
            details={"skip_build": True, "rebuild_from_source": True},
        )
    profile = _get_profile(manifest, profile_name)
    overrides = _normalize_and_validate_overrides(
        manifest, profile_name, profile, local_file_overrides
    )
    spill_dir = cache_dir / ".duckdb_spill"
    t_total_start = time.perf_counter()

    timings: dict[str, float] = {
        "fetch": 0.0,
        "fetch_release": 0.0,
        "verify_raw": 0.0,
        "prepare_original": 0.0,
        "prepare_ordered": 0.0,
        "verify_prepared": 0.0,
    }
    fetch_results: list[FetchResult] = []
    release_fetches: list[ReleaseFetchResult] = []
    if rebuild_from_source:
        verified_variants: dict[str, VariantVerificationResult] = {}
        missing_paths = {
            vname: prepared_variant_path(
                cache_dir, manifest, manifest_digest, profile_name, variant
            )
            for vname, variant in profile.variants.items()
        }
        all_replayed = False
        materialization_modes: dict[str, str] = {}
    else:
        t_check = time.perf_counter()
        verified_variants, missing_paths = _check_existing_prepared(
            cache_dir,
            manifest,
            manifest_digest,
            profile_name,
            profile,
            verify_mode=verify_mode,
            local_file_overrides=overrides,
            spill_dir=spill_dir,
            mem_limit=mem_limit,
        )
        timings["verify_prepared"] += time.perf_counter() - t_check

        all_replayed = len(missing_paths) == 0
        materialization_modes = {vname: "cached_replay" for vname in verified_variants}

    staged_promotions: list[tuple[str, Path, Path]] = []
    staged_release_indices: dict[str, int] = {}
    if not all_replayed:
        if skip_build:
            missing_desc = {k: str(v) for k, v in sorted(missing_paths.items())}
            raise CacheMissingOfflineError(
                f"Prepared cache missing for {manifest.dataset_id}/{profile_name} "
                f"(tier={profile.tier}) with skip_build enabled; rebuild locally or configure "
                "local_files in ltseq-datasets.config.json",
                details={
                    "dataset_id": manifest.dataset_id,
                    "profile": profile_name,
                    "tier": profile.tier,
                    "distribution": profile.distribution,
                    "missing_variants": missing_desc,
                },
            )

        release_candidates: dict[str, Path] = {}
        rebuild_candidates: dict[str, Path] = {}
        for vname, vpath in missing_paths.items():
            variant = profile.variants[vname]
            if (
                profile.distribution == "release_asset"
                and prefer_release
                and not rebuild_from_source
                and variant.release_asset_url
            ):
                release_candidates[vname] = vpath
            else:
                rebuild_candidates[vname] = vpath

        if rebuild_candidates:
            expected_duckdb = manifest.tool_versions.get("duckdb")
            actual_duckdb = duckdb.__version__
            if expected_duckdb and actual_duckdb != expected_duckdb:
                raise VerificationError(
                    f"DuckDB version mismatch for rebuilding {manifest.dataset_id}@{manifest.snapshot_id}: "
                    f"manifest pins duckdb=={expected_duckdb}, installed duckdb=={actual_duckdb}",
                    details={
                        "dataset_id": manifest.dataset_id,
                        "snapshot_id": manifest.snapshot_id,
                        "expected_duckdb_version": expected_duckdb,
                        "actual_duckdb_version": actual_duckdb,
                    },
                )

        try:
            for vname, vpath in release_candidates.items():
                variant = profile.variants[vname]
                stage_path = vpath.with_name(f"{vpath.name}.stage.{os.getpid()}")
                staged_promotions.append((vname, stage_path, vpath))
                rfres = fetch_release_asset(
                    variant,
                    stage_path,
                    offline=offline,
                    timeout_seconds=timeout_seconds,
                )
                staged_release_indices[vname] = len(release_fetches)
                release_fetches.append(rfres)
                timings["fetch_release"] += rfres.fetch_seconds
                t_verify = time.perf_counter()
                verified_variants[vname] = verify_variant_file(
                    stage_path,
                    variant,
                    manifest.schema,
                    is_cached_replay=(verify_mode == "sha256"),
                    verify_mode=verify_mode,
                    spill_dir=spill_dir,
                    mem_limit=mem_limit,
                )
                timings["verify_prepared"] += time.perf_counter() - t_verify
                materialization_modes[vname] = "release_asset"

            if rebuild_candidates:
                for src in manifest.sources:
                    fres = fetch_source(
                        src, cache_dir, offline=offline, timeout_seconds=timeout_seconds
                    )
                    fetch_results.append(fres)
                    timings["fetch"] += fres.fetch_seconds
                    timings["verify_raw"] += fres.verify_seconds

                sources_and_paths = [
                    (src, fres.path)
                    for src, fres in zip(manifest.sources, fetch_results, strict=True)
                ]

                for vname, vpath in rebuild_candidates.items():
                    variant = profile.variants[vname]
                    stage_path = vpath.with_name(f"{vpath.name}.stage.{os.getpid()}")
                    staged_promotions.append((vname, stage_path, vpath))
                    t_prep = time.perf_counter()
                    materialize_variant_with_duckdb(
                        sources_and_paths,
                        profile.selection,
                        variant.ordering,
                        manifest.physical_layout,
                        profile.row_group_size,
                        stage_path,
                        anonymization=manifest.anonymization,
                        spill_dir=spill_dir,
                        mem_limit=mem_limit,
                    )
                    elapsed = time.perf_counter() - t_prep
                    timing_key = f"prepare_{vname}"
                    timings[timing_key] = timings.get(timing_key, 0.0) + elapsed

                t_verify = time.perf_counter()
                for vname in rebuild_candidates:
                    variant = profile.variants[vname]
                    stage_path = next(
                        s_path for name, s_path, _ in staged_promotions if name == vname
                    )
                    verified_variants[vname] = verify_variant_file(
                        stage_path,
                        variant,
                        manifest.schema,
                        is_cached_replay=False,
                        verify_mode="full",
                        spill_dir=spill_dir,
                        mem_limit=mem_limit,
                    )
                    materialization_modes[vname] = "rebuilt_from_source"
                timings["verify_prepared"] += time.perf_counter() - t_verify

            if "original" in verified_variants and "ordered" in verified_variants:
                verify_original_and_ordered_membership(
                    verified_variants["original"], verified_variants["ordered"]
                )

            for vname, stage_path, final_path in staged_promotions:
                os.replace(stage_path, final_path)
                verified_variants[vname] = dataclasses.replace(
                    verified_variants[vname], path=final_path
                )
                if vname in staged_release_indices:
                    idx = staged_release_indices[vname]
                    release_fetches[idx] = dataclasses.replace(
                        release_fetches[idx], path=final_path
                    )
        except Exception:
            for _, stage_path, _ in staged_promotions:
                with contextlib.suppress(OSError):
                    stage_path.unlink(missing_ok=True)
            raise
    elif "original" in verified_variants and "ordered" in verified_variants:
        verify_original_and_ordered_membership(
            verified_variants["original"], verified_variants["ordered"]
        )

    distinct_modes = set(materialization_modes.values())
    if all_replayed:
        overall_mode = "cached_replay"
    elif len(distinct_modes) == 1:
        overall_mode = next(iter(distinct_modes))
    else:
        overall_mode = "mixed"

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
            "tier": profile.tier,
            "distribution": profile.distribution,
        },
        "offline": offline,
        "skip_build": skip_build,
        "verify_mode": verify_mode,
        "replayed_from_prepared_cache": all_replayed,
        "materialization_mode": overall_mode,
        "tool_versions": tool_versions(),
        "timing_seconds": rounded_timings,
        "sources": [fr.to_dict() for fr in fetch_results],
        "release_fetches": [rf.to_dict() for rf in release_fetches],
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
    config: CatalogConfig | None = None,
    offline: bool | None = None,
    skip_build: bool | None = None,
    prefer_release: bool | None = None,
    rebuild_from_source: bool = False,
    verify_mode: str | None = None,
    local_file_overrides: dict[str, Path] | None = None,
    expected_manifest_digest: str | None = None,
    timeout_seconds: float = 120.0,
    mem_limit: str | None = None,
) -> dict[str, Any]:
    """High-level entry point for consumers such as ``Lychee-Technology/ltseq#599``.

    Does not implicitly auto-discover config files on disk. Pass ``config=load_config(...)``
    to apply a JSON configuration file; explicit keyword arguments always take precedence
    over ``config``. Environment variables are ignored.
    """
    if config is not None:
        validate_config_against_catalog(catalog_root, config)
    manifest, digest, _ = resolve_manifest(
        catalog_root,
        snapshot_id,
        dataset_id,
        expected_manifest_digest=expected_manifest_digest,
    )
    profile = _get_profile(manifest, profile_name)
    if config is not None:
        resolved_cache = cache_dir if cache_dir is not None else config.cache_dir
        resolved_offline = config.offline if offline is None else offline
        resolved_prefer_release = (
            config.prefer_release if prefer_release is None else prefer_release
        )
        resolved_verify_mode = config.verify_mode if verify_mode is None else verify_mode
        resolved_mem_limit = config.mem_limit if mem_limit is None else mem_limit
        if skip_build is not None:
            resolved_skip_build = skip_build
        elif rebuild_from_source:
            resolved_skip_build = False
        else:
            resolved_skip_build = config.should_skip_build(manifest.dataset_id, profile.tier)
        if local_file_overrides is not None:
            resolved_overrides = local_file_overrides
        elif rebuild_from_source:
            resolved_overrides = {}
        else:
            resolved_overrides = config.local_file_overrides_for_profile(
                manifest.dataset_id, profile_name
            )
    else:
        resolved_cache = cache_dir if cache_dir is not None else default_cache_dir()
        resolved_offline = False if offline is None else offline
        resolved_prefer_release = True if prefer_release is None else prefer_release
        resolved_verify_mode = "full" if verify_mode is None else verify_mode
        resolved_mem_limit = DEFAULT_MEM_LIMIT if mem_limit is None else mem_limit
        resolved_skip_build = False if skip_build is None else skip_build
        resolved_overrides = local_file_overrides
    return prepare_profile(
        manifest,
        digest,
        profile_name,
        resolved_cache,
        offline=resolved_offline,
        skip_build=resolved_skip_build,
        prefer_release=resolved_prefer_release,
        rebuild_from_source=rebuild_from_source,
        verify_mode=resolved_verify_mode,
        local_file_overrides=resolved_overrides,
        timeout_seconds=timeout_seconds,
        mem_limit=resolved_mem_limit,
    )


__all__ = [
    "CorruptedCacheError",
    "default_cache_dir",
    "materialize",
    "materialize_variant_with_duckdb",
    "prepare_profile",
    "prepared_variant_path",
    "receipt_path",
    "select_indices",
    "tool_versions",
    "verify_profile",
    "write_parquet_from_sql",
]
