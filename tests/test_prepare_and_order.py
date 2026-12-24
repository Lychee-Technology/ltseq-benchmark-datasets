"""Tests for pure DuckDB selection, tie-breaking, float canonicalization, and boundary stats."""

from __future__ import annotations

from pathlib import Path

import duckdb

from ltseq_datasets import (
    OrderingSpec,
    PhysicalLayoutSpec,
    SelectionSpec,
    SortKeySpec,
    SourceFileSpec,
    compute_boundary_stats,
    compute_row_multiset_digest,
    compute_row_order_digest,
    materialize_variant_with_duckdb,
    read_parquet_metadata,
    select_indices,
    sha256_file,
    verify_parquet_order,
    write_parquet_from_sql,
)


def test_uniform_stride_selection_is_deterministic_and_captures_tail_nulls() -> None:
    total = 1000
    tail_null_start = 950
    col = [None if i >= tail_null_start else i for i in range(total)]
    sel = SelectionSpec(
        strategy="uniform_stride",
        target_rows=100,
        formula="(i * total_rows) // target_rows for i in range(target_rows)",
    )
    idx1 = select_indices(total, sel)
    idx2 = select_indices(total, sel)
    assert idx1 is not None and idx1 == idx2
    assert len(idx1) == 100
    assert sum(1 for i in idx1 if col[i] is None) == 5


def test_multi_file_tie_breaking_and_identical_row_membership(tmp_path: Path) -> None:
    f0 = tmp_path / "f0.parquet"
    f1 = tmp_path / "f1.parquet"
    write_parquet_from_sql(
        "SELECT * FROM (VALUES (1::BIGINT, 'f0_0'), (1::BIGINT, 'f0_1'), (2::BIGINT, 'f0_2')) t(k, src)",
        f0,
        PhysicalLayoutSpec("parquet", "2.6", "2.0", "zstd", 3, True, True, True),
        row_group_size=4,
    )
    write_parquet_from_sql(
        "SELECT * FROM (VALUES (1::BIGINT, 'f1_0'), (0::BIGINT, 'f1_1'), (1::BIGINT, 'f1_2')) t(k, src)",
        f1,
        PhysicalLayoutSpec("parquet", "2.6", "2.0", "zstd", 3, True, True, True),
        row_group_size=4,
    )
    s0 = SourceFileSpec("s0", "f0.parquet", "http://127.0.0.1/f0", "r1", 1, "0" * 64, "parquet")
    s1 = SourceFileSpec("s1", "f1.parquet", "http://127.0.0.1/f1", "r1", 1, "0" * 64, "parquet")
    sel = SelectionSpec("full", None, "all rows")
    layout = PhysicalLayoutSpec("parquet", "2.6", "2.0", "zstd", 3, True, True, True)
    p_orig = tmp_path / "orig.parquet"
    p_ord = tmp_path / "ord.parquet"
    p_ord_2 = tmp_path / "ord2.parquet"

    materialize_variant_with_duckdb(
        [(s0, f0), (s1, f1)],
        sel,
        OrderingSpec("source", (), "nulls_last", "source_file_index_asc,source_row_index_asc"),
        layout,
        row_group_size=2,
        dest=p_orig,
    )
    ord_spec = OrderingSpec(
        "sorted",
        (SortKeySpec("k", "asc"),),
        "nulls_last",
        "source_file_index_asc,source_row_index_asc",
    )
    materialize_variant_with_duckdb([(s0, f0), (s1, f1)], sel, ord_spec, layout, 2, p_ord)
    materialize_variant_with_duckdb([(s0, f0), (s1, f1)], sel, ord_spec, layout, 2, p_ord_2)

    _, _, created_by, orig_schema = read_parquet_metadata(p_orig)
    _, _, _, ord_schema = read_parquet_metadata(p_ord)
    assert created_by.startswith("DuckDB")
    assert [c.name for c in orig_schema] == ["k", "src"]
    assert orig_schema == ord_schema

    con = duckdb.connect()
    try:
        src_vals = [r[0] for r in con.sql(f"SELECT src FROM read_parquet('{p_ord}')").fetchall()]
    finally:
        con.close()
    assert src_vals == ["f1_1", "f0_0", "f0_1", "f1_0", "f1_2", "f0_2"]

    assert compute_row_multiset_digest(p_orig) == compute_row_multiset_digest(p_ord)
    assert compute_row_order_digest(p_orig) != compute_row_order_digest(p_ord)
    assert verify_parquet_order(p_ord, [SortKeySpec("k", "asc")]).passed is True
    assert sha256_file(p_ord) == sha256_file(p_ord_2)


def test_row_order_digest_independent_of_row_group_size(tmp_path: Path) -> None:
    layout = PhysicalLayoutSpec("parquet", "2.6", "2.0", "zstd", 3, True, True, True)
    sql = "SELECT i AS a, 's' || CAST(i AS VARCHAR) AS b FROM range(500) t(i)"
    p1 = tmp_path / "rg17.parquet"
    p2 = tmp_path / "rg250.parquet"
    write_parquet_from_sql(sql, p1, layout, row_group_size=17)
    write_parquet_from_sql(sql, p2, layout, row_group_size=250)
    assert compute_row_order_digest(p1, batch_size=64) == compute_row_order_digest(
        p2, batch_size=64
    )


def test_float_signed_zero_and_nan_canonicalize_identically(tmp_path: Path) -> None:
    layout = PhysicalLayoutSpec("parquet", "2.6", "2.0", "zstd", 3, True, True, True)
    p1 = tmp_path / "f1.parquet"
    p2 = tmp_path / "f2.parquet"
    write_parquet_from_sql(
        "SELECT * FROM (VALUES (-0.0::DOUBLE), (CAST('nan' AS DOUBLE)), (NULL::DOUBLE)) t(x)",
        p1,
        layout,
        row_group_size=4,
    )
    write_parquet_from_sql(
        "SELECT * FROM (VALUES (0.0::DOUBLE), (CAST('nan' AS DOUBLE)), (NULL::DOUBLE)) t(x)",
        p2,
        layout,
        row_group_size=4,
    )
    assert compute_row_order_digest(p1) == compute_row_order_digest(p2)
    assert compute_row_multiset_digest(p1) == compute_row_multiset_digest(p2)


def test_boundary_stats_counts_null_runs_and_density(tmp_path: Path) -> None:
    p = tmp_path / "runs.parquet"
    write_parquet_from_sql(
        "SELECT * FROM (VALUES (1::BIGINT), (1), (1), (2), (NULL), (NULL), (1)) t(k)",
        p,
        PhysicalLayoutSpec("parquet", "2.6", "2.0", "zstd", 3, True, True, True),
        row_group_size=4,
    )
    stats = compute_boundary_stats(p, "k")
    assert stats.row_count == 7
    assert stats.distinct_values == 3  # 1, 2, NULL
    assert stats.null_count == 2
    assert stats.run_count == 4  # [1,1,1], [2], [None,None], [1]
    assert stats.max_run_length == 3
    assert stats.avg_run_length == round(7 / 4, 6)
    assert stats.boundary_density == round(4 / 7, 10)
