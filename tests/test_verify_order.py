"""Tests for pure DuckDB Parquet order verification, nulls_last, seams, and NaN handling."""

from __future__ import annotations

from pathlib import Path

import duckdb

from ltseq_datasets import SortKeySpec, verify_parquet_order


def _write_rgs(path: Path, sql_parts: list[str]) -> Path:
    con = duckdb.connect()
    try:
        # Write each part as its own Parquet file then merge via single-row-group files,
        # or write via DuckDB with ROW_GROUP_SIZE matching each chunk when sizes are equal.
        union_sql = " UNION ALL ".join(sql_parts)
        con.execute(
            f"COPY ({union_sql}) TO '{path}' (FORMAT PARQUET, PARQUET_VERSION V2, ROW_GROUP_SIZE 2)"
        )
    finally:
        con.close()
    return path


def test_sorted_compound_asc_desc_across_row_groups_passes(tmp_path: Path) -> None:
    path = _write_rgs(
        tmp_path / "ok.parquet",
        [
            "SELECT * FROM (VALUES (1::BIGINT, 10::BIGINT), (1::BIGINT, 5::BIGINT)) t(k0, k1)",
            "SELECT * FROM (VALUES (2::BIGINT, 100::BIGINT), (2::BIGINT, 50::BIGINT)) t(k0, k1)",
            "SELECT * FROM (VALUES (2::BIGINT, NULL::BIGINT), (NULL::BIGINT, 1::BIGINT)) t(k0, k1)",
            "SELECT * FROM (VALUES (NULL::BIGINT, NULL::BIGINT), (NULL::BIGINT, NULL::BIGINT)) t(k0, k1)",
        ],
    )
    rep = verify_parquet_order(path, [SortKeySpec("k0", "asc"), SortKeySpec("k1", "desc")])
    assert rep.passed is True
    assert rep.total_violations == 0


def test_intra_row_group_and_seam_violations_detected(tmp_path: Path) -> None:
    con = duckdb.connect()
    try:
        intra_path = tmp_path / "intra.parquet"
        con.execute(
            f"COPY (SELECT * FROM (VALUES (1), (3), (2), (4)) t(k)) "
            f"TO '{intra_path}' (FORMAT PARQUET, ROW_GROUP_SIZE 4)"
        )
        rep_intra = verify_parquet_order(intra_path, [SortKeySpec("k", "asc")])
        assert rep_intra.passed is False
        assert rep_intra.intra_violations == 1
        assert rep_intra.seam_violations == 0

        # Build a genuine 2-row-group file (DuckDB flushes row groups at >=2048-row vector boundaries):
        # RG0=[0..2047] (sorted), RG1=[1000..3047] (sorted), seam 2047 -> 1000 is a violation.
        seam_path = tmp_path / "seam.parquet"
        con.execute(
            f"COPY ("
            f"SELECT i::BIGINT AS k FROM range(2048) t(i) "
            f"UNION ALL "
            f"SELECT (1000 + i)::BIGINT AS k FROM range(2048) t(i)"
            f") TO '{seam_path}' (FORMAT PARQUET, ROW_GROUP_SIZE 2048)"
        )
        rg_count = con.sql(
            f"SELECT num_row_groups FROM parquet_file_metadata('{seam_path}')"
        ).fetchall()[0][0]
        assert rg_count == 2
        rep_seam = verify_parquet_order(seam_path, [SortKeySpec("k", "asc")])
        assert rep_seam.passed is False
        assert rep_seam.intra_violations == 0
        assert rep_seam.seam_violations == 1
        assert rep_seam.samples[0].row_group == -1
        assert rep_seam.samples[0].prev_values == {"k": 2047}
        assert rep_seam.samples[0].curr_values == {"k": 1000}
    finally:
        con.close()


def test_nulls_last_for_asc_and_desc_and_secondary_null_does_not_mask(tmp_path: Path) -> None:
    con = duckdb.connect()
    try:
        p_null = tmp_path / "null_first.parquet"
        con.execute(
            f"COPY (SELECT * FROM (VALUES (NULL::BIGINT), (1::BIGINT)) t(k)) "
            f"TO '{p_null}' (FORMAT PARQUET)"
        )
        assert verify_parquet_order(p_null, [SortKeySpec("k", "asc")]).passed is False
        assert verify_parquet_order(p_null, [SortKeySpec("k", "desc")]).passed is False

        # (2, NULL) followed by (1, 0): NULL in k1 must NOT hide the violation in k0.
        p_mask = tmp_path / "mask.parquet"
        con.execute(
            f"COPY (SELECT * FROM (VALUES (2::BIGINT, NULL::BIGINT), (1::BIGINT, 0::BIGINT)) t(k0, k1)) "
            f"TO '{p_mask}' (FORMAT PARQUET)"
        )
        rep = verify_parquet_order(p_mask, [SortKeySpec("k0", "asc"), SortKeySpec("k1", "asc")])
        assert rep.passed is False
        assert rep.intra_violations == 1
    finally:
        con.close()


def test_missing_sort_key_fails_even_on_empty_or_one_row_file(tmp_path: Path) -> None:
    con = duckdb.connect()
    try:
        empty = tmp_path / "empty.parquet"
        con.execute(f"COPY (SELECT 1::BIGINT AS a WHERE FALSE) TO '{empty}' (FORMAT PARQUET)")
        rep_empty = verify_parquet_order(empty, [SortKeySpec("missing_col", "asc")])
        assert rep_empty.passed is False
        assert rep_empty.missing_keys == ("missing_col",)

        one = tmp_path / "one.parquet"
        con.execute(f"COPY (SELECT 42::BIGINT AS a) TO '{one}' (FORMAT PARQUET)")
        rep_one = verify_parquet_order(one, [SortKeySpec("missing_col", "asc")])
        assert rep_one.passed is False
        assert rep_one.missing_keys == ("missing_col",)
    finally:
        con.close()


def test_nan_ordering_matches_duckdb_sort(tmp_path: Path) -> None:
    con = duckdb.connect()
    try:
        asc_path = tmp_path / "nan_asc.parquet"
        con.execute(
            f"COPY (SELECT * FROM (VALUES "
            f"(CAST('-inf' AS DOUBLE)), (-1.0), (0.0), (2.0), (CAST('inf' AS DOUBLE)), "
            f"(CAST('nan' AS DOUBLE)), (NULL::DOUBLE)) t(x)) TO '{asc_path}' (FORMAT PARQUET)"
        )
        assert verify_parquet_order(asc_path, [SortKeySpec("x", "asc")]).passed is True

        desc_path = tmp_path / "nan_desc.parquet"
        con.execute(
            f"COPY (SELECT * FROM (VALUES "
            f"(CAST('nan' AS DOUBLE)), (CAST('inf' AS DOUBLE)), (2.0), (0.0), (-1.0), "
            f"(CAST('-inf' AS DOUBLE)), (NULL::DOUBLE)) t(x)) TO '{desc_path}' (FORMAT PARQUET)"
        )
        assert verify_parquet_order(desc_path, [SortKeySpec("x", "desc")]).passed is True

        bad_asc = tmp_path / "nan_bad_asc.parquet"
        con.execute(
            f"COPY (SELECT * FROM (VALUES (CAST('nan' AS DOUBLE)), (1.0)) t(x)) "
            f"TO '{bad_asc}' (FORMAT PARQUET)"
        )
        assert verify_parquet_order(bad_asc, [SortKeySpec("x", "asc")]).passed is False

        bad_desc = tmp_path / "nan_bad_desc.parquet"
        con.execute(
            f"COPY (SELECT * FROM (VALUES (1.0), (CAST('nan' AS DOUBLE))) t(x)) "
            f"TO '{bad_desc}' (FORMAT PARQUET)"
        )
        assert verify_parquet_order(bad_desc, [SortKeySpec("x", "desc")]).passed is False
    finally:
        con.close()


def test_verify_variant_file_checks_boundary_stats(synthetic_catalog, tmp_path: Path) -> None:
    import dataclasses

    import pytest

    from ltseq_datasets import (
        CorruptedCacheError,
        DatasetManifest,
        VerificationError,
        materialize,
        verify_variant_file,
    )

    catalog_root, manifest_dict, digest, _ = synthetic_catalog
    cache_dir = tmp_path / "cache"
    rep = materialize(
        catalog_root,
        "v0.2.0",
        "fixture_events",
        "small",
        cache_dir=cache_dir,
        rebuild_from_source=True,
        expected_manifest_digest=digest,
    )
    manifest = DatasetManifest.from_dict(manifest_dict)
    orig_variant = manifest.profiles["small"].variants["original"]
    orig_path = Path(rep["variants"]["original"]["path"])

    bad_stats = dataclasses.replace(orig_variant.boundary_stats, run_count=9999)
    bad_variant = dataclasses.replace(orig_variant, boundary_stats=bad_stats)

    with pytest.raises(VerificationError, match="boundary_stats mismatch"):
        verify_variant_file(orig_path, bad_variant, manifest.schema, is_cached_replay=False)

    with pytest.raises(CorruptedCacheError, match="boundary_stats mismatch"):
        verify_variant_file(orig_path, bad_variant, manifest.schema, is_cached_replay=True)
