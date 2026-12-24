"""Tests for deterministic selection, tie-breaking, float canonicalization, and boundary stats."""

from __future__ import annotations

import struct
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from ltseq_datasets import (
    OrderingSpec,
    PhysicalLayoutSpec,
    SelectionSpec,
    SortKeySpec,
    build_variant_table,
    compute_boundary_stats,
    compute_row_multiset_digest,
    compute_row_order_digest,
    select_indices,
    sha256_file,
    verify_parquet_order,
    write_canonical_parquet,
)


def test_uniform_stride_selection_is_deterministic_and_captures_tail_nulls() -> None:
    total = 1000
    tail_null_start = 950
    col = pa.array([None if i >= tail_null_start else i for i in range(total)], type=pa.int64())
    sel = SelectionSpec(
        strategy="uniform_stride",
        target_rows=100,
        formula="(i * total_rows) // target_rows for i in range(target_rows)",
    )
    idx1 = select_indices(total, sel)
    idx2 = select_indices(total, sel)
    assert idx1 is not None and idx1.equals(idx2)
    assert len(idx1) == 100
    sampled = col.take(idx1)
    assert sampled.null_count == 5


def test_multi_file_tie_breaking_and_identical_row_membership(tmp_path: Path) -> None:
    t0 = pa.table({"k": [1, 1, 2], "src": ["f0_0", "f0_1", "f0_2"]})
    t1 = pa.table({"k": [1, 0, 1], "src": ["f1_0", "f1_1", "f1_2"]})
    sel = SelectionSpec("full", None, "all rows")
    source_ord = OrderingSpec(
        "source", (), "nulls_last", "source_file_index_asc,source_row_index_asc"
    )
    sorted_ord = OrderingSpec(
        "sorted",
        (SortKeySpec("k", "asc"),),
        "nulls_last",
        "source_file_index_asc,source_row_index_asc",
    )

    orig = build_variant_table([t0, t1], sel, source_ord)
    ordered = build_variant_table([t0, t1], sel, sorted_ord)

    # Exact schema preserved (no leaked internal tie-breaker columns).
    assert orig.schema == t0.schema
    assert ordered.schema == t0.schema
    assert ordered["src"].to_pylist() == ["f1_1", "f0_0", "f0_1", "f1_0", "f1_2", "f0_2"]

    assert compute_row_multiset_digest(orig) == compute_row_multiset_digest(ordered)
    assert compute_row_order_digest(orig) != compute_row_order_digest(ordered)

    layout = PhysicalLayoutSpec("parquet", "2.6", "2.0", "zstd", 3, True, True, True)
    p_orig = tmp_path / "orig.parquet"
    p_ord = tmp_path / "ord.parquet"
    write_canonical_parquet(orig, p_orig, layout, row_group_size=2)
    write_canonical_parquet(ordered, p_ord, layout, row_group_size=2)
    assert verify_parquet_order(p_ord, [SortKeySpec("k", "asc")]).passed is True

    # Writing identical table twice with canonical DuckDB layout produces identical file SHA-256.
    assert pq.ParquetFile(p_ord).metadata.created_by.startswith("DuckDB")
    p_ord_2 = tmp_path / "ord2.parquet"
    write_canonical_parquet(ordered, p_ord_2, layout, row_group_size=2)
    assert sha256_file(p_ord) == sha256_file(p_ord_2)


def test_row_order_digest_independent_of_row_group_size(tmp_path: Path) -> None:
    tbl = pa.table({"a": list(range(500)), "b": [f"s{i}" for i in range(500)]})
    p1 = tmp_path / "rg17.parquet"
    p2 = tmp_path / "rg250.parquet"
    pq.write_table(tbl, p1, row_group_size=17)
    pq.write_table(tbl, p2, row_group_size=250)
    assert compute_row_order_digest(p1, batch_size=64) == compute_row_order_digest(
        p2, batch_size=64
    )


def test_float_signed_zero_and_nan_payloads_canonicalize_identically() -> None:
    nan1 = struct.unpack("<d", struct.pack("<Q", 0x7FF8000000000001))[0]
    nan2 = struct.unpack("<d", struct.pack("<Q", 0xFFF8000000000002))[0]
    t1 = pa.table({"x": pa.array([-0.0, nan1, None], type=pa.float64())})
    t2 = pa.table({"x": pa.array([0.0, nan2, None], type=pa.float64())})
    assert compute_row_order_digest(t1) == compute_row_order_digest(t2)
    assert compute_row_multiset_digest(t1) == compute_row_multiset_digest(t2)


def test_boundary_stats_counts_null_runs_and_density() -> None:
    tbl = pa.table({"k": pa.array([1, 1, 1, 2, None, None, 1], type=pa.int64())})
    stats = compute_boundary_stats(tbl, "k")
    assert stats.row_count == 7
    assert stats.distinct_values == 3  # 1, 2, NULL
    assert stats.null_count == 2
    assert stats.run_count == 4  # [1,1,1], [2], [None,None], [1]
    assert stats.max_run_length == 3
    assert stats.avg_run_length == round(7 / 4, 6)
    assert stats.boundary_density == round(4 / 7, 10)
