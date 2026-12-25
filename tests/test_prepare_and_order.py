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


def _row_group_sizes(path: Path) -> list[int]:
    con = duckdb.connect()
    try:
        rows = con.sql(
            f"SELECT row_group_id, max(row_group_num_rows) "
            f"FROM parquet_metadata('{path}') GROUP BY 1 ORDER BY 1"
        ).fetchall()
        return [int(n) for _, n in rows]
    finally:
        con.close()


def _assert_exact_row_groups_and_thread_determinism(
    sources_and_paths: list[tuple[SourceFileSpec, Path]],
    layout: PhysicalLayoutSpec,
    row_group_size: int,
    tmp_path: Path,
    prefix: str,
) -> None:
    from ltseq_datasets.prepare import _build_variant_sql, _parquet_copy_options
    from ltseq_datasets.readers import source_select_sql, sql_quote_str

    sel = SelectionSpec("full", None, "all rows")
    ord_spec = OrderingSpec(
        "source", (), "nulls_last", "source_file_index_asc,source_row_index_asc"
    )
    out = tmp_path / f"{prefix}_mat.parquet"
    materialize_variant_with_duckdb(sources_and_paths, sel, ord_spec, layout, row_group_size, out)
    rg_sizes = _row_group_sizes(out)
    assert len(rg_sizes) >= 2
    assert all(sz == row_group_size for sz in rg_sizes[:-1]), rg_sizes
    assert rg_sizes[-1] <= row_group_size, rg_sizes

    hashes: dict[int, tuple[str, int]] = {}
    for threads in (1, 4):
        con = duckdb.connect(config={"preserve_insertion_order": "true", "threads": str(threads)})
        try:
            source_queries = [source_select_sql(src, p) for src, p in sources_and_paths]
            cols = [
                d[0]
                for d in con.execute(
                    f"SELECT * FROM ({source_queries[0]}) AS _s LIMIT 0"
                ).description
            ]
            sql = _build_variant_sql(con, source_queries, cols, sel, ord_spec)
            t_out = tmp_path / f"{prefix}_t{threads}.parquet"
            copy_opts = _parquet_copy_options(layout, row_group_size)
            con.execute(f"COPY ({sql}) TO {sql_quote_str(str(t_out))} ({copy_opts})")
            t_rgs = _row_group_sizes(t_out)
            assert t_rgs == rg_sizes, (threads, t_rgs, rg_sizes)
            hashes[threads] = sha256_file(t_out)
        finally:
            con.close()
    assert hashes[1] == hashes[4]
    assert hashes[1] == sha256_file(out)


def test_full_source_exact_row_groups_variable_length_gzip_and_multifile_parquet(
    tmp_path: Path,
) -> None:
    import gzip

    layout = PhysicalLayoutSpec("parquet", "2.6", "2.0", "zstd", 3, True, True, True)
    rg_size = 65_536

    # 1. Variable-length gzipped Wikimedia-style text source (>2 RGs).
    wm_path = tmp_path / "wm_var.gz"
    with gzip.open(wm_path, "wt", encoding="utf-8") as f:
        for i in range(150_000):
            title = "Page_" + ("a" * ((i * 37) % 120)) + f"_{i}"
            f.write(f"en {title} {(i % 100) + 1} 0\n")
    wm_sha, wm_size = sha256_file(wm_path)
    wm_src = SourceFileSpec(
        "wm",
        wm_path.name,
        "http://127.0.0.1/wm_var.gz",
        "r1",
        wm_size,
        wm_sha,
        "wikimedia_pageviews_gz",
        source_timestamp="2024-01-15T12:00:00Z",
    )
    _assert_exact_row_groups_and_thread_determinism(
        [(wm_src, wm_path)], layout, rg_size, tmp_path, "wm"
    )

    # 2. Multi-file Parquet source with non-2048-multiple input row group sizes (50,000).
    pq1 = tmp_path / "s1.parquet"
    pq2 = tmp_path / "s2.parquet"
    write_parquet_from_sql(
        "SELECT i AS a, 'x' || CAST(i AS VARCHAR) AS b FROM range(150000) t(i)",
        pq1,
        layout,
        row_group_size=50_000,
    )
    write_parquet_from_sql(
        "SELECT (i + 150000) AS a, 'x' || CAST(i AS VARCHAR) AS b FROM range(150000) t(i)",
        pq2,
        layout,
        row_group_size=50_000,
    )
    s1_sha, s1_sz = sha256_file(pq1)
    s2_sha, s2_sz = sha256_file(pq2)
    s1 = SourceFileSpec("s1", pq1.name, "http://127.0.0.1/s1", "r1", s1_sz, s1_sha, "parquet")
    s2 = SourceFileSpec("s2", pq2.name, "http://127.0.0.1/s2", "r1", s2_sz, s2_sha, "parquet")
    _assert_exact_row_groups_and_thread_determinism(
        [(s1, pq1), (s2, pq2)], layout, rg_size, tmp_path, "pq"
    )
