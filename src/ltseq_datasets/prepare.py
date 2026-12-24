"""Deterministic selection, ordering, Parquet writing, and profile materialization."""

from __future__ import annotations

import contextlib
import json
import os
import platform
import time
from collections.abc import Sequence
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from ltseq_datasets import __version__
from ltseq_datasets.errors import (
    CorruptedCacheError,
    ManifestError,
)
from ltseq_datasets.fetch import FetchResult, fetch_source
from ltseq_datasets.manifest import (
    DatasetManifest,
    OrderingSpec,
    PhysicalLayoutSpec,
    ProfileSpec,
    SelectionSpec,
    VariantSpec,
    resolve_manifest,
)
from ltseq_datasets.readers import read_source_table
from ltseq_datasets.verify import (
    VariantVerificationResult,
    verify_original_and_ordered_membership,
    verify_variant_file,
)

_TIE_FILE_COL = "__ltseq_ds_source_file_index"
_TIE_ROW_COL = "__ltseq_ds_source_row_index"


def tool_versions() -> dict[str, str]:
    return {
        "catalog_package": __version__,
        "python": platform.python_version(),
        "pyarrow": pa.__version__,
    }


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
    """Apply deterministic selection and ordering to one or more source tables.

    Internal ``(__ltseq_ds_source_file_index, __ltseq_ds_source_row_index)``
    tie-breaker columns are attached before sorting and dropped afterward so the
    output schema matches the source schema exactly.
    """
    if not raw_tables:
        raise ValueError("raw_tables must not be empty")

    original_schema = raw_tables[0].schema
    tagged: list[pa.Table] = []
    for file_idx, tbl in enumerate(raw_tables):
        n = tbl.num_rows
        with_ids = tbl.append_column(
            _TIE_FILE_COL, pa.array([file_idx] * n, type=pa.int32())
        ).append_column(_TIE_ROW_COL, pa.array(range(n), type=pa.int64()))
        tagged.append(with_ids)

    combined = tagged[0] if len(tagged) == 1 else pa.concat_tables(tagged)
    indices = select_indices(combined.num_rows, selection)
    selected = combined.take(indices) if indices is not None else combined

    if ordering.mode == "sorted":
        sort_keys = [
            (
                key.column,
                "ascending" if key.direction == "asc" else "descending",
                "at_end",
            )
            for key in ordering.keys
        ]
        # Deterministic tie-breaker preserving source order on equal sort keys.
        sort_keys.append((_TIE_FILE_COL, "ascending", "at_end"))
        sort_keys.append((_TIE_ROW_COL, "ascending", "at_end"))
        sort_idx = pc.sort_indices(selected, sort_keys=sort_keys)
        selected = selected.take(sort_idx)

    return selected.select(original_schema.names)


def write_canonical_parquet(
    table: pa.Table,
    dest: Path,
    layout: PhysicalLayoutSpec,
    row_group_size: int,
) -> None:
    """Atomically write a Parquet file with pinned canonical physical layout options."""
    dest.parent.mkdir(parents=True, exist_ok=True)
    part = dest.with_name(f"{dest.name}.part.{os.getpid()}")
    try:
        kwargs: dict[str, Any] = {
            "row_group_size": row_group_size,
            "compression": layout.compression,
            "use_dictionary": layout.use_dictionary,
            "write_statistics": layout.write_statistics,
            "version": layout.version,
            "data_page_version": layout.data_page_version,
            "store_schema": layout.store_schema,
        }
        if layout.compression_level is not None and layout.compression != "none":
            kwargs["compression_level"] = layout.compression_level
        pq.write_table(table, part, **kwargs)
        os.replace(part, dest)
    except Exception:
        with contextlib.suppress(OSError):
            part.unlink(missing_ok=True)
        raise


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
) -> dict[str, Any]:
    """Fetch (if needed), deterministically prepare, and verify all variants of a profile.

    - If all prepared variant files already exist in cache and verify cleanly,
      returns immediately without touching the network (``fetch=0.0``).
    - If any existing cached raw or prepared file is corrupted, raises
      :class:`CorruptedCacheError` without overwriting it.
    - Measures ``fetch``, ``verify_raw``, ``prepare_original``,
      ``prepare_ordered``, ``verify_prepared``, and ``total_preparation``
      separately.
    """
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
        # Need raw sources to build missing prepared variant(s).
        for src in manifest.sources:
            fres = fetch_source(src, cache_dir, offline=offline, timeout_seconds=timeout_seconds)
            fetch_results.append(fres)
            timings["fetch"] += fres.fetch_seconds
            timings["verify_raw"] += fres.verify_seconds

        raw_tables = [
            read_source_table(src, fres.path)
            for src, fres in zip(manifest.sources, fetch_results, strict=True)
        ]

        for vname, vpath in missing_paths.items():
            variant = profile.variants[vname]
            t_prep = time.perf_counter()
            vtable = build_variant_table(raw_tables, profile.selection, variant.ordering)
            write_canonical_parquet(vtable, vpath, manifest.physical_layout, profile.row_group_size)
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
) -> dict[str, Any]:
    """High-level entry point for consumers such as ``Lychee-Technology/ltseq#599``.

    Resolves and digest-pins the manifest, fetches (unless offline/cached),
    prepares deterministically, verifies every output digest and row membership
    invariant, and returns a structured JSON-serializable report.
    """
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
    )


__all__ = [
    "CorruptedCacheError",
    "build_variant_table",
    "default_cache_dir",
    "materialize",
    "prepare_profile",
    "prepared_variant_path",
    "receipt_path",
    "select_indices",
    "tool_versions",
    "verify_profile",
    "write_canonical_parquet",
]
