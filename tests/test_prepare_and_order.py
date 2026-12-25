"""Tests for pure DuckDB selection, tie-breaking, float canonicalization, and boundary stats."""

from __future__ import annotations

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


def _reference_row_digests(path: Path, batch_size: int) -> tuple[str, str]:
    import hashlib
    import struct

    from ltseq_datasets.hashing import canonical_json_bytes

    _, _, _, schema = read_parquet_metadata(path)
    schema_raw = canonical_json_bytes(
        [{"name": c.name, "arrow_type": c.arrow_type, "nullable": c.nullable} for c in schema]
    )

    con = duckdb.connect()
    try:
        rows = con.execute(f"SELECT * FROM read_parquet('{path}')").fetchall()
    finally:
        con.close()

    def _fmt(val: object, arrow_type: str) -> str:
        import math

        if val is None:
            return "N"
        t = arrow_type.lower()
        if t in ("double", "float", "float32", "float64"):
            f = float(val)  # type: ignore[arg-type]
            if math.isnan(f):
                return "V:NaN"
            if f == 0.0:
                return "V:0.0"
            return f"V:{f!r}" if f.is_integer() is False else f"V:{val}"
        if t in ("string", "large_string", "utf8"):
            s = str(val)
            return f"V:{len(s)}:{s}"
        return f"V:{val}"

    row_hashes = [
        hashlib.sha256(
            "|".join(_fmt(v, c.arrow_type) for v, c in zip(row, schema, strict=True)).encode(
                "utf-8"
            )
        ).hexdigest()
        for row in rows
    ]

    def _digest_for(hashes: list[str]) -> str:
        h = hashlib.sha256()
        h.update(struct.pack("<Q", len(schema_raw)))
        h.update(schema_raw)
        for start in range(0, len(hashes), batch_size):
            blk = "".join(hashes[start : start + batch_size]).encode("ascii")
            h.update(hashlib.sha256(blk).hexdigest().encode("ascii"))
        h.update(struct.pack("<Q", len(hashes)))
        return h.hexdigest()

    return _digest_for(row_hashes), _digest_for(sorted(row_hashes))


def test_streaming_row_digests_match_reference_across_block_boundaries(tmp_path: Path) -> None:
    layout = PhysicalLayoutSpec("parquet", "2.6", "2.0", "zstd", 3, True, True, True)
    cases = [
        (
            "empty",
            "SELECT 1::BIGINT AS k, 0.0::DOUBLE AS x, ''::VARCHAR AS s WHERE FALSE",
        ),
        (
            "one",
            "SELECT 7::BIGINT AS k, -0.0::DOUBLE AS x, 'hello'::VARCHAR AS s",
        ),
        (
            "exact_128",
            "SELECT i::BIGINT AS k, "
            "CASE WHEN i % 10 = 0 THEN NULL::DOUBLE "
            "WHEN i % 10 = 1 THEN CAST('nan' AS DOUBLE) "
            "WHEN i % 10 = 2 THEN -0.0::DOUBLE "
            "ELSE (i * 0.5)::DOUBLE END AS x, "
            "CASE WHEN i % 7 = 0 THEN NULL::VARCHAR ELSE 'v_' || CAST(i AS VARCHAR) END AS s "
            "FROM range(128) t(i)",
        ),
        (
            "partial_150",
            "SELECT i::BIGINT AS k, "
            "CASE WHEN i % 10 = 0 THEN NULL::DOUBLE "
            "WHEN i % 10 = 1 THEN CAST('nan' AS DOUBLE) "
            "WHEN i % 10 = 2 THEN -0.0::DOUBLE "
            "ELSE (i * 0.5)::DOUBLE END AS x, "
            "CASE WHEN i % 7 = 0 THEN NULL::VARCHAR ELSE 'v_' || CAST(i AS VARCHAR) END AS s "
            "FROM range(150) t(i)",
        ),
    ]
    for name, sql in cases:
        p = tmp_path / f"{name}.parquet"
        write_parquet_from_sql(sql, p, layout, row_group_size=32)
        exp_order, exp_multiset = _reference_row_digests(p, batch_size=64)
        assert compute_row_order_digest(p, batch_size=64) == exp_order, name
        assert compute_row_multiset_digest(p, batch_size=64) == exp_multiset, name

    p_one = tmp_path / "one.parquet"
    with pytest.raises(ValueError, match="batch_size must be >= 1"):
        compute_row_order_digest(p_one, batch_size=0)
    with pytest.raises(ValueError, match="batch_size must be >= 1"):
        compute_row_multiset_digest(p_one, batch_size=0)


def test_row_digests_and_full_verify_succeed_under_tight_memory_limit(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from ltseq_datasets import VariantSpec, verify_variant_file

    # Pin DuckDB threads so the 200 MB limit test is deterministic on 12+ core hosts.
    real_connect = duckdb.connect

    def _connect_4_threads(*args: Any, **kwargs: Any) -> duckdb.DuckDBPyConnection:
        cfg = dict(kwargs.get("config") or {})
        cfg.setdefault("threads", "4")
        kwargs["config"] = cfg
        return real_connect(*args, **kwargs)

    monkeypatch.setattr(duckdb, "connect", _connect_4_threads)

    layout = PhysicalLayoutSpec("parquet", "2.6", "2.0", "zstd", 3, True, True, True)
    p = tmp_path / "tight_mem_1_5m.parquet"
    spill = tmp_path / "spill"
    write_parquet_from_sql(
        "SELECT (i % 257)::BIGINT AS k, (i * 17 % 1000000)::BIGINT AS v, "
        "'s_' || CAST(i AS VARCHAR) AS s FROM range(1500000) t(i)",
        p,
        layout,
        row_group_size=65_536,
    )

    exp_order = compute_row_order_digest(p, spill_dir=spill)
    exp_multiset = compute_row_multiset_digest(p, spill_dir=spill)
    assert compute_row_order_digest(p, spill_dir=spill, mem_limit="200MB") == exp_order
    assert compute_row_multiset_digest(p, spill_dir=spill, mem_limit="200MB") == exp_multiset

    fsha, fsize = sha256_file(p)
    num_rows, num_rgs, _, schema = read_parquet_metadata(p)
    variant = VariantSpec(
        name="original",
        filename=p.name,
        release_asset_url=None,
        ordering=OrderingSpec(
            "source", (), "nulls_last", "source_file_index_asc,source_row_index_asc"
        ),
        row_count=num_rows,
        row_groups=num_rgs,
        size_bytes=fsize,
        file_sha256=fsha,
        row_order_digest=exp_order,
        row_multiset_digest=exp_multiset,
        boundary_stats=compute_boundary_stats(p, "k", spill_dir=spill, mem_limit="200MB"),
    )
    res = verify_variant_file(
        p,
        variant,
        schema,
        is_cached_replay=True,
        verify_mode="full",
        spill_dir=spill,
        mem_limit="200MB",
    )
    assert res.row_order_digest == exp_order
    assert res.row_multiset_digest == exp_multiset


def test_multifile_materialize_stages_sequentially_under_tight_memory_and_cleans_temp_db(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    real_connect = duckdb.connect

    def _connect_4_threads(*args: Any, **kwargs: Any) -> duckdb.DuckDBPyConnection:
        cfg = dict(kwargs.get("config") or {})
        cfg.setdefault("threads", "4")
        kwargs["config"] = cfg
        return real_connect(*args, **kwargs)

    monkeypatch.setattr(duckdb, "connect", _connect_4_threads)

    layout = PhysicalLayoutSpec("parquet", "2.6", "2.0", "zstd", 3, True, True, True)
    sources_and_paths: list[tuple[SourceFileSpec, Path]] = []
    for idx in range(12):
        src_path = tmp_path / f"part_{idx:02d}.parquet"
        offset = idx * 25_000
        write_parquet_from_sql(
            f"SELECT ((i + {offset}) % 257)::BIGINT AS k, "
            f"'row_' || CAST(i + {offset} AS VARCHAR) AS s "
            "FROM range(25000) t(i)",
            src_path,
            layout,
            row_group_size=10_000,
        )
        src_sha, src_size = sha256_file(src_path)
        sources_and_paths.append(
            (
                SourceFileSpec(
                    f"p{idx:02d}",
                    src_path.name,
                    f"http://127.0.0.1/{src_path.name}",
                    "r1",
                    src_size,
                    src_sha,
                    "parquet",
                ),
                src_path,
            )
        )

    sel = SelectionSpec("full", None, "all rows")
    spill_dir = tmp_path / "spill"
    out_dir = tmp_path / "out"
    orig_path = out_dir / "orig.parquet"
    ord_path = out_dir / "ord.parquet"
    rg_size = 65_536

    materialize_variant_with_duckdb(
        sources_and_paths,
        sel,
        OrderingSpec("source", (), "nulls_last", "source_file_index_asc,source_row_index_asc"),
        layout,
        rg_size,
        orig_path,
        spill_dir=spill_dir,
        mem_limit="200MB",
    )
    materialize_variant_with_duckdb(
        sources_and_paths,
        sel,
        OrderingSpec(
            "sorted",
            (SortKeySpec("k", "asc"),),
            "nulls_last",
            "source_file_index_asc,source_row_index_asc",
        ),
        layout,
        rg_size,
        ord_path,
        spill_dir=spill_dir,
        mem_limit="200MB",
    )

    orig_rows, _, _, _ = read_parquet_metadata(orig_path)
    ord_rows, _, _, _ = read_parquet_metadata(ord_path)
    assert orig_rows == 300_000
    assert ord_rows == 300_000
    assert _row_group_sizes(orig_path) == [65_536, 65_536, 65_536, 65_536, 37_856]
    assert _row_group_sizes(ord_path) == [65_536, 65_536, 65_536, 65_536, 37_856]
    assert compute_row_multiset_digest(
        orig_path, spill_dir=spill_dir, mem_limit="200MB"
    ) == compute_row_multiset_digest(ord_path, spill_dir=spill_dir, mem_limit="200MB")
    assert (
        verify_parquet_order(
            ord_path, [SortKeySpec("k", "asc")], spill_dir=spill_dir, mem_limit="200MB"
        ).passed
        is True
    )
    assert list(spill_dir.glob("*.duckdb*")) == []
    assert list(out_dir.glob("*.duckdb*")) == []


def test_multifile_wikimedia_gz_preserves_nullable_schema(tmp_path: Path) -> None:
    import gzip

    sources_and_paths: list[tuple[SourceFileSpec, Path]] = []
    for hour in (0, 1):
        gz_path = tmp_path / f"pageviews-20240101-{hour:02d}0000.gz"
        with gzip.open(gz_path, "wt", encoding="utf-8") as f:
            for i in range(100):
                f.write(f"en Page_{hour}_{i} {i + 1} 0\n")
        gz_sha, gz_size = sha256_file(gz_path)
        sources_and_paths.append(
            (
                SourceFileSpec(
                    f"wm_{hour}",
                    gz_path.name,
                    f"http://127.0.0.1/{gz_path.name}",
                    "r1",
                    gz_size,
                    gz_sha,
                    "wikimedia_pageviews_gz",
                    source_timestamp=f"2024-01-01T{hour:02d}:00:00Z",
                ),
                gz_path,
            )
        )

    layout = PhysicalLayoutSpec("parquet", "2.6", "2.0", "zstd", 3, True, True, True)
    out = tmp_path / "wm_multi.parquet"
    spill = tmp_path / "spill"
    materialize_variant_with_duckdb(
        sources_and_paths,
        SelectionSpec("full", None, "all rows"),
        OrderingSpec("source", (), "nulls_last", "source_file_index_asc,source_row_index_asc"),
        layout,
        row_group_size=128,
        dest=out,
        spill_dir=spill,
        mem_limit="200MB",
    )
    num_rows, _, _, schema = read_parquet_metadata(out)
    assert num_rows == 200
    nullable_by_col = {c.name: c.nullable for c in schema}
    assert nullable_by_col == {
        "hour_ts": False,
        "domain_code": True,
        "page_title": True,
        "count_views": True,
        "response_size": True,
    }
    assert list(spill.glob("*.duckdb*")) == []
