"""Pure DuckDB physical Parquet order verification, boundary stats, and output verification."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from ltseq_datasets.config import VALID_VERIFY_MODES
from ltseq_datasets.errors import (
    CacheMissingOfflineError,
    CorruptedCacheError,
    ManifestError,
    OrderViolationError,
    ReasonCode,
    RowMembershipMismatchError,
    SchemaMismatchError,
)
from ltseq_datasets.hashing import (
    compute_row_multiset_digest,
    compute_row_order_digest,
    open_duckdb_spill_con,
    sha256_file,
)
from ltseq_datasets.manifest import (
    BoundaryStats,
    ColumnSchema,
    SortKeySpec,
    VariantSpec,
)
from ltseq_datasets.readers import read_parquet_metadata, sql_quote_ident, sql_quote_str


@dataclass(frozen=True)
class OrderViolation:
    row_group: int  # -1 indicates a cross-row-group seam violation
    row_offset: int
    prev_values: dict[str, Any]
    curr_values: dict[str, Any]

    def to_dict(self) -> dict[str, Any]:
        return {
            "row_group": self.row_group,
            "row_offset": self.row_offset,
            "prev_values": self.prev_values,
            "curr_values": self.curr_values,
        }


@dataclass(frozen=True)
class OrderReport:
    passed: bool
    intra_violations: int
    seam_violations: int
    missing_keys: tuple[str, ...] = ()
    samples: tuple[OrderViolation, ...] = ()

    @property
    def total_violations(self) -> int:
        return self.intra_violations + self.seam_violations

    def to_dict(self) -> dict[str, Any]:
        return {
            "passed": self.passed,
            "intra_violations": self.intra_violations,
            "seam_violations": self.seam_violations,
            "missing_keys": list(self.missing_keys),
            "samples": [s.to_dict() for s in self.samples],
        }


@dataclass(frozen=True)
class VariantVerificationResult:
    variant: str
    path: Path
    size_bytes: int
    row_count: int
    row_groups: int
    file_sha256: str
    row_order_digest: str
    row_multiset_digest: str
    schema: tuple[ColumnSchema, ...]
    order_report: OrderReport | None = None
    boundary_stats: BoundaryStats | None = None
    extra: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        out: dict[str, Any] = {
            "variant": self.variant,
            "path": str(self.path),
            "size_bytes": self.size_bytes,
            "row_count": self.row_count,
            "row_groups": self.row_groups,
            "file_sha256": self.file_sha256,
            "row_order_digest": self.row_order_digest,
            "row_multiset_digest": self.row_multiset_digest,
        }
        if self.order_report is not None:
            out["order_report"] = self.order_report.to_dict()
        if self.boundary_stats is not None:
            out["boundary_stats"] = self.boundary_stats.to_dict()
        return out


def _is_float_type(arrow_type: str) -> bool:
    return arrow_type.lower() in ("double", "float", "float32", "float64")


def _key_compare_sql(prev_col: str, curr_col: str, *, asc: bool, is_float: bool) -> tuple[str, str]:
    """Return ``(violation_expr, equal_expr)`` SQL booleans matching DuckDB ``NULLS LAST``.

    - ``NULL == NULL``
    - non-NULL before ``NULL`` is in order
    - ``NULL`` before non-NULL is a violation
    - for float32/float64, ``NaN == NaN``; in ASC ``NaN`` is after ``+inf`` and
      before ``NULL``; in DESC ``NaN`` comes first (before ``+inf``) and ``NULL``
      is still last
    """
    if is_float:
        if asc:
            viol = (
                f"(CASE "
                f"WHEN {prev_col} IS NULL AND {curr_col} IS NOT NULL THEN TRUE "
                f"WHEN {prev_col} IS NULL OR {curr_col} IS NULL THEN FALSE "
                f"WHEN isnan({prev_col}) AND NOT isnan({curr_col}) THEN TRUE "
                f"WHEN isnan({prev_col}) OR isnan({curr_col}) THEN FALSE "
                f"ELSE {curr_col} < {prev_col} END)"
            )
        else:
            viol = (
                f"(CASE "
                f"WHEN {prev_col} IS NULL AND {curr_col} IS NOT NULL THEN TRUE "
                f"WHEN {prev_col} IS NULL OR {curr_col} IS NULL THEN FALSE "
                f"WHEN NOT isnan({prev_col}) AND isnan({curr_col}) THEN TRUE "
                f"WHEN isnan({prev_col}) OR isnan({curr_col}) THEN FALSE "
                f"ELSE {curr_col} > {prev_col} END)"
            )
        eq = f"({prev_col} IS NOT DISTINCT FROM {curr_col})"
        return viol, eq

    op = "<" if asc else ">"
    viol = (
        f"(CASE "
        f"WHEN {prev_col} IS NULL AND {curr_col} IS NOT NULL THEN TRUE "
        f"WHEN {prev_col} IS NULL OR {curr_col} IS NULL THEN FALSE "
        f"ELSE {curr_col} {op} {prev_col} END)"
    )
    eq = f"({prev_col} IS NOT DISTINCT FROM {curr_col})"
    return viol, eq


def verify_parquet_order(
    path: Path,
    keys: Sequence[SortKeySpec],
    *,
    null_order: str = "nulls_last",
    max_samples: int = 5,
    spill_dir: Path | None = None,
    mem_limit: str | None = None,
) -> OrderReport:
    """Verify physical sort order of a Parquet file across intra-RG and cross-RG seams via DuckDB."""
    if null_order != "nulls_last":
        raise ValueError(f"Unsupported null_order {null_order!r}; only 'nulls_last' is supported")
    if not keys:
        raise ValueError("At least one sort key must be provided")

    num_rows, _, _, schema = read_parquet_metadata(path)
    type_by_name = {c.name: c.arrow_type for c in schema}
    # Check missing columns BEFORE any row-count short-circuit so 0-row/1-row files fail.
    missing = tuple(k.column for k in keys if k.column not in type_by_name)
    if missing:
        return OrderReport(
            passed=False,
            intra_violations=0,
            seam_violations=0,
            missing_keys=missing,
        )
    if num_rows <= 1:
        return OrderReport(passed=True, intra_violations=0, seam_violations=0)

    qpath = sql_quote_str(str(path))
    con = open_duckdb_spill_con(spill_dir=spill_dir, mem_limit=mem_limit)
    try:
        # Compute cross-RG seam global row indices (first row of every non-empty RG after the first).
        rg_rows = con.sql(
            f"SELECT row_group_id, max(row_group_num_rows) AS rg_n "
            f"FROM parquet_metadata({qpath}) "
            f"GROUP BY row_group_id "
            f"ORDER BY row_group_id"
        ).fetchall()
        seam_to_rg: dict[int, int] = {}
        rg_bounds: list[tuple[int, int, int]] = []  # (start, end, rg_idx)
        offset = 0
        seen_non_empty = False
        for rg_id, rg_n in rg_rows:
            n = int(rg_n)
            if n == 0:
                continue
            if seen_non_empty:
                seam_to_rg[offset] = int(rg_id)
            rg_bounds.append((offset, offset + n, int(rg_id)))
            offset += n
            seen_non_empty = True

        key_cols_sql = ", ".join(sql_quote_ident(k.column) for k in keys)
        lag_cols_sql = ", ".join(
            f"LAG({sql_quote_ident(k.column)}) OVER (ORDER BY __rid) AS __prev_{i}, "
            f"{sql_quote_ident(k.column)} AS __curr_{i}"
            for i, k in enumerate(keys)
        )

        # Build lexicographic compound violation condition matching DuckDB NULLS LAST.
        viol_terms: list[str] = []
        tie_terms: list[str] = []
        for i, key in enumerate(keys):
            v_expr, eq_expr = _key_compare_sql(
                f"__prev_{i}",
                f"__curr_{i}",
                asc=(key.direction == "asc"),
                is_float=_is_float_type(type_by_name[key.column]),
            )
            if tie_terms:
                viol_terms.append(f"(({' AND '.join(tie_terms)}) AND {v_expr})")
            else:
                viol_terms.append(v_expr)
            tie_terms.append(eq_expr)
        compound_viol = " OR ".join(viol_terms)

        if seam_to_rg:
            seam_list = ", ".join(str(idx) for idx in sorted(seam_to_rg))
            is_seam_sql = f"(__rid IN ({seam_list}))"
        else:
            is_seam_sql = "FALSE"

        base_sql = (
            f"WITH _n AS ("
            f"SELECT (row_number() OVER () - 1) AS __rid, {key_cols_sql} "
            f"FROM read_parquet({qpath})"
            f"), _p AS ("
            f"SELECT __rid, {lag_cols_sql} FROM _n"
            f"), _v AS ("
            f"SELECT * FROM _p WHERE __rid > 0 AND ({compound_viol})"
            f") "
        )

        counts = con.sql(
            base_sql + f"SELECT "
            f"COALESCE(sum(CASE WHEN {is_seam_sql} THEN 0 ELSE 1 END), 0), "
            f"COALESCE(sum(CASE WHEN {is_seam_sql} THEN 1 ELSE 0 END), 0) "
            f"FROM _v"
        ).fetchall()
        intra_violations = int(counts[0][0])
        seam_violations = int(counts[0][1])

        samples: list[OrderViolation] = []
        if (intra_violations + seam_violations) > 0 and max_samples > 0:
            select_pairs = ", ".join(f"__prev_{i}, __curr_{i}" for i in range(len(keys)))
            sample_rows = con.sql(
                base_sql
                + f"SELECT __rid, {select_pairs} FROM _v ORDER BY __rid LIMIT {max_samples}"
            ).fetchall()
            for row in sample_rows:
                rid = int(row[0])
                prev_vals = {keys[i].column: row[1 + 2 * i] for i in range(len(keys))}
                curr_vals = {keys[i].column: row[2 + 2 * i] for i in range(len(keys))}
                if rid in seam_to_rg:
                    samples.append(
                        OrderViolation(
                            row_group=-1,
                            row_offset=seam_to_rg[rid],
                            prev_values=prev_vals,
                            curr_values=curr_vals,
                        )
                    )
                else:
                    rg_idx = 0
                    rel_off = rid
                    for start, end, rg_id in rg_bounds:
                        if start <= rid < end:
                            rg_idx = rg_id
                            rel_off = rid - start
                            break
                    samples.append(
                        OrderViolation(
                            row_group=rg_idx,
                            row_offset=rel_off,
                            prev_values=prev_vals,
                            curr_values=curr_vals,
                        )
                    )
    finally:
        con.close()

    return OrderReport(
        passed=(intra_violations == 0 and seam_violations == 0),
        intra_violations=intra_violations,
        seam_violations=seam_violations,
        samples=tuple(samples),
    )


def compute_boundary_stats(
    path: Path,
    key_column: str,
    *,
    spill_dir: Path | None = None,
    mem_limit: str | None = None,
) -> BoundaryStats:
    """Compute exact run-length and boundary-density stats on ``key_column`` via DuckDB.

    Consecutive NULLs (and consecutive NaNs) form a single run; a transition
    between NULL and non-NULL starts a new run.
    """
    qpath = sql_quote_str(str(path))
    qcol = sql_quote_ident(key_column)
    con = open_duckdb_spill_con(spill_dir=spill_dir, mem_limit=mem_limit)
    try:
        agg = con.sql(
            f"WITH _n AS ("
            f"SELECT (row_number() OVER () - 1) AS __rid, {qcol} AS __k "
            f"FROM read_parquet({qpath})"
            f"), _b AS ("
            f"SELECT __rid, __k, "
            f"CASE WHEN __rid = 0 OR (__k IS DISTINCT FROM LAG(__k) OVER (ORDER BY __rid)) "
            f"THEN 1 ELSE 0 END AS __is_start "
            f"FROM _n"
            f"), _g AS ("
            f"SELECT __k, sum(__is_start) OVER (ORDER BY __rid) AS __run_id FROM _b"
            f"), _runs AS ("
            f"SELECT __run_id, count(*) AS __run_len FROM _g GROUP BY __run_id"
            f") "
            f"SELECT "
            f"(SELECT count(*) FROM _n), "
            f"(SELECT count(DISTINCT __k) + CASE WHEN count(*) - count(__k) > 0 THEN 1 ELSE 0 END FROM _n), "
            f"(SELECT count(*) - count(__k) FROM _n), "
            f"(SELECT count(*) FROM _runs), "
            f"(SELECT COALESCE(max(__run_len), 0) FROM _runs)"
        ).fetchall()
    finally:
        con.close()

    row_count = int(agg[0][0])
    if row_count == 0:
        return BoundaryStats(
            key_column=key_column,
            row_count=0,
            distinct_values=0,
            null_count=0,
            run_count=0,
            avg_run_length=0.0,
            max_run_length=0,
            boundary_density=0.0,
        )

    distinct_values = int(agg[0][1])
    null_count = int(agg[0][2])
    run_count = int(agg[0][3])
    max_run_length = int(agg[0][4])
    return BoundaryStats(
        key_column=key_column,
        row_count=row_count,
        distinct_values=distinct_values,
        null_count=null_count,
        run_count=run_count,
        avg_run_length=round(row_count / run_count, 6),
        max_run_length=max_run_length,
        boundary_density=round(run_count / row_count, 10),
    )


def verify_variant_file(
    path: Path,
    variant: VariantSpec,
    expected_schema: Sequence[ColumnSchema],
    *,
    is_cached_replay: bool = False,
    verify_mode: str = "full",
    spill_dir: Path | None = None,
    mem_limit: str | None = None,
) -> VariantVerificationResult:
    """Verify a materialized Parquet variant against its manifest specification via DuckDB.

    ``verify_mode`` controls cached replay cost:
    - ``"full"``: verifies size, SHA-256, metadata, schema, sort order, canonical
      row-order digest, row-multiset digest, and boundary stats.
    - ``"sha256"``: only permitted on cached replay; cryptographically verifies
      ``size_bytes`` + ``file_sha256`` plus Parquet metadata (schema, row count,
      row groups) and skips redundant full-table scans on multi-GB files.
    """
    from ltseq_datasets.errors import VerificationError

    if verify_mode not in VALID_VERIFY_MODES:
        raise ManifestError(
            f"Invalid verify_mode {verify_mode!r}; expected one of {sorted(VALID_VERIFY_MODES)}"
        )

    if not path.is_file():
        raise CacheMissingOfflineError(
            f"Prepared variant {variant.name!r} not found at {path}",
            details={"variant": variant.name, "path": str(path)},
        )

    mismatch_cls = CorruptedCacheError if is_cached_replay else VerificationError

    actual_sha, actual_size = sha256_file(path)
    if actual_size != variant.size_bytes or actual_sha != variant.file_sha256:
        raise mismatch_cls(
            f"File digest mismatch for variant {variant.name!r} at {path}: "
            f"expected ({variant.size_bytes} bytes, sha256={variant.file_sha256}), "
            f"got ({actual_size} bytes, sha256={actual_sha})",
            details={
                "variant": variant.name,
                "path": str(path),
                "expected_size_bytes": variant.size_bytes,
                "actual_size_bytes": actual_size,
                "expected_file_sha256": variant.file_sha256,
                "actual_file_sha256": actual_sha,
            },
        )

    try:
        actual_rows, actual_rgs, _, actual_schema = read_parquet_metadata(path)
    except Exception as exc:
        raise mismatch_cls(
            f"Failed to read Parquet metadata for variant {variant.name!r} at {path}: {exc}",
            details={"variant": variant.name, "path": str(path), "error": str(exc)},
        ) from exc

    expected_cols = tuple(expected_schema)
    if actual_schema != expected_cols:
        raise SchemaMismatchError(
            f"Schema mismatch for variant {variant.name!r} at {path}",
            details={
                "variant": variant.name,
                "path": str(path),
                "expected": [c.__dict__ for c in expected_cols],
                "actual": [c.__dict__ for c in actual_schema],
            },
        )

    if actual_rows != variant.row_count or actual_rgs != variant.row_groups:
        raise mismatch_cls(
            f"Row/row-group count mismatch for variant {variant.name!r}: "
            f"expected ({variant.row_count} rows, {variant.row_groups} rgs), "
            f"got ({actual_rows} rows, {actual_rgs} rgs)",
            details={
                "variant": variant.name,
                "expected_row_count": variant.row_count,
                "actual_row_count": actual_rows,
                "expected_row_groups": variant.row_groups,
                "actual_row_groups": actual_rgs,
            },
        )

    if verify_mode == "sha256" and is_cached_replay:
        return VariantVerificationResult(
            variant=variant.name,
            path=path,
            size_bytes=actual_size,
            row_count=actual_rows,
            row_groups=actual_rgs,
            file_sha256=actual_sha,
            row_order_digest=variant.row_order_digest,
            row_multiset_digest=variant.row_multiset_digest,
            schema=actual_schema,
            order_report=None,
            boundary_stats=variant.boundary_stats,
            extra={"verify_mode": "sha256"},
        )

    order_report: OrderReport | None = None
    if variant.ordering.mode == "sorted":
        order_report = verify_parquet_order(
            path,
            variant.ordering.keys,
            null_order=variant.ordering.null_order,
            spill_dir=spill_dir,
            mem_limit=mem_limit,
        )
        if not order_report.passed:
            raise OrderViolationError(
                f"Physical sort order violation in variant {variant.name!r} at {path}",
                details={"variant": variant.name, "order_report": order_report.to_dict()},
            )

    actual_order_digest = compute_row_order_digest(path, spill_dir=spill_dir, mem_limit=mem_limit)
    if actual_order_digest != variant.row_order_digest:
        raise mismatch_cls(
            f"row_order_digest mismatch for variant {variant.name!r}: "
            f"expected {variant.row_order_digest}, got {actual_order_digest}",
            details={
                "variant": variant.name,
                "expected_row_order_digest": variant.row_order_digest,
                "actual_row_order_digest": actual_order_digest,
            },
        )

    actual_multiset_digest = compute_row_multiset_digest(
        path, spill_dir=spill_dir, mem_limit=mem_limit
    )
    if actual_multiset_digest != variant.row_multiset_digest:
        raise mismatch_cls(
            f"row_multiset_digest mismatch for variant {variant.name!r}: "
            f"expected {variant.row_multiset_digest}, got {actual_multiset_digest}",
            details={
                "variant": variant.name,
                "expected_row_multiset_digest": variant.row_multiset_digest,
                "actual_row_multiset_digest": actual_multiset_digest,
            },
        )

    boundary_stats = compute_boundary_stats(
        path, variant.boundary_stats.key_column, spill_dir=spill_dir, mem_limit=mem_limit
    )
    if boundary_stats != variant.boundary_stats:
        raise mismatch_cls(
            f"boundary_stats mismatch for variant {variant.name!r}: "
            f"expected {variant.boundary_stats.to_dict()}, got {boundary_stats.to_dict()}",
            details={
                "variant": variant.name,
                "expected_boundary_stats": variant.boundary_stats.to_dict(),
                "actual_boundary_stats": boundary_stats.to_dict(),
            },
        )
    return VariantVerificationResult(
        variant=variant.name,
        path=path,
        size_bytes=actual_size,
        row_count=actual_rows,
        row_groups=actual_rgs,
        file_sha256=actual_sha,
        row_order_digest=actual_order_digest,
        row_multiset_digest=actual_multiset_digest,
        schema=actual_schema,
        order_report=order_report,
        boundary_stats=boundary_stats,
        extra={"verify_mode": "full"},
    )


def verify_original_and_ordered_membership(
    original_res: VariantVerificationResult,
    ordered_res: VariantVerificationResult,
) -> None:
    """Assert that ``original`` and ``ordered`` variants contain the exact same row multiset."""
    if original_res.schema != ordered_res.schema:
        raise RowMembershipMismatchError(
            "original and ordered variants have different schemas",
            reason_code=ReasonCode.ROW_MEMBERSHIP_MISMATCH,
        )
    if original_res.row_count != ordered_res.row_count:
        raise RowMembershipMismatchError(
            f"original/ordered row_count mismatch: {original_res.row_count} != {ordered_res.row_count}",
            details={
                "original_row_count": original_res.row_count,
                "ordered_row_count": ordered_res.row_count,
            },
        )
    if original_res.row_multiset_digest != ordered_res.row_multiset_digest:
        raise RowMembershipMismatchError(
            "original and ordered variants differ in row_multiset_digest",
            details={
                "original_row_multiset_digest": original_res.row_multiset_digest,
                "ordered_row_multiset_digest": ordered_res.row_multiset_digest,
            },
        )
