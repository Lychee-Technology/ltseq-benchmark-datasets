"""Tests for physical Parquet order verification, nulls_last, seams, and NaN handling."""

from __future__ import annotations

from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from ltseq_datasets import SortKeySpec, verify_parquet_order


def _write_rgs(path: Path, tables: list[pa.Table]) -> Path:
    with pq.ParquetWriter(path, tables[0].schema) as writer:
        for tbl in tables:
            writer.write_table(tbl, row_group_size=max(1, tbl.num_rows))
    return path


def test_sorted_compound_asc_desc_across_row_groups_passes(tmp_path: Path) -> None:
    rg0 = pa.table({"k0": [1, 1, 2], "k1": [10, 5, 100]})
    rg1 = pa.table({"k0": [2, 2, None], "k1": [50, None, 1]})
    rg2 = pa.table(
        {
            "k0": pa.array([None, None], type=pa.int64()),
            "k1": pa.array([None, None], type=pa.int64()),
        }
    )
    path = _write_rgs(tmp_path / "ok.parquet", [rg0, rg1, rg2])

    rep = verify_parquet_order(path, [SortKeySpec("k0", "asc"), SortKeySpec("k1", "desc")])
    assert rep.passed is True
    assert rep.total_violations == 0


def test_intra_row_group_and_seam_violations_detected(tmp_path: Path) -> None:
    intra_path = tmp_path / "intra.parquet"
    pq.write_table(pa.table({"k": [1, 3, 2, 4]}), intra_path)
    rep_intra = verify_parquet_order(intra_path, [SortKeySpec("k", "asc")])
    assert rep_intra.passed is False
    assert rep_intra.intra_violations == 1
    assert rep_intra.seam_violations == 0

    # Each RG is internally sorted, but RG0 ends with 5 and RG1 starts with 4.
    rg0 = pa.table({"k": [1, 5]})
    rg1 = pa.table({"k": [4, 6]})
    seam_path = _write_rgs(tmp_path / "seam.parquet", [rg0, rg1])
    rep_seam = verify_parquet_order(seam_path, [SortKeySpec("k", "asc")])
    assert rep_seam.passed is False
    assert rep_seam.intra_violations == 0
    assert rep_seam.seam_violations == 1


def test_nulls_last_for_asc_and_desc_and_secondary_null_does_not_mask(tmp_path: Path) -> None:
    # NULL followed by value violates nulls_last for BOTH asc and desc.
    p_asc = tmp_path / "null_first_asc.parquet"
    pq.write_table(pa.table({"k": [None, 1]}), p_asc)
    assert verify_parquet_order(p_asc, [SortKeySpec("k", "asc")]).passed is False
    assert verify_parquet_order(p_asc, [SortKeySpec("k", "desc")]).passed is False

    # (2, NULL) followed by (1, 0): NULL in k1 must NOT hide the violation in k0.
    p_mask = tmp_path / "mask.parquet"
    pq.write_table(pa.table({"k0": [2, 1], "k1": [None, 0]}), p_mask)
    rep = verify_parquet_order(p_mask, [SortKeySpec("k0", "asc"), SortKeySpec("k1", "asc")])
    assert rep.passed is False
    assert rep.intra_violations == 1


def test_missing_sort_key_fails_even_on_empty_or_one_row_file(tmp_path: Path) -> None:
    empty = tmp_path / "empty.parquet"
    pq.write_table(pa.table({"a": pa.array([], type=pa.int64())}), empty)
    rep_empty = verify_parquet_order(empty, [SortKeySpec("missing_col", "asc")])
    assert rep_empty.passed is False
    assert rep_empty.missing_keys == ("missing_col",)

    one = tmp_path / "one.parquet"
    pq.write_table(pa.table({"a": pa.array([42], type=pa.int64())}), one)
    rep_one = verify_parquet_order(one, [SortKeySpec("missing_col", "asc")])
    assert rep_one.passed is False
    assert rep_one.missing_keys == ("missing_col",)


def test_nan_ordering_matches_duckdb_sort(tmp_path: Path) -> None:
    asc_path = tmp_path / "nan_asc.parquet"
    pq.write_table(
        pa.table({"x": [float("-inf"), -1.0, 0.0, 2.0, float("inf"), float("nan"), None]}),
        asc_path,
    )
    assert verify_parquet_order(asc_path, [SortKeySpec("x", "asc")]).passed is True

    # DuckDB DESC NULLS LAST orders: [nan, +inf, ..., -inf, NULL]
    desc_path = tmp_path / "nan_desc.parquet"
    pq.write_table(
        pa.table({"x": [float("nan"), float("inf"), 2.0, 0.0, -1.0, float("-inf"), None]}),
        desc_path,
    )
    assert verify_parquet_order(desc_path, [SortKeySpec("x", "desc")]).passed is True

    bad_asc = tmp_path / "nan_bad_asc.parquet"
    pq.write_table(pa.table({"x": [float("nan"), 1.0]}), bad_asc)
    assert verify_parquet_order(bad_asc, [SortKeySpec("x", "asc")]).passed is False

    bad_desc = tmp_path / "nan_bad_desc.parquet"
    pq.write_table(pa.table({"x": [1.0, float("nan")]}), bad_desc)
    assert verify_parquet_order(bad_desc, [SortKeySpec("x", "desc")]).passed is False
