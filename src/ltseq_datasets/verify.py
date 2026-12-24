"""Physical Parquet order verification, boundary/run-length stats, and output verification."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from ltseq_datasets.errors import (
    CacheMissingOfflineError,
    CorruptedCacheError,
    OrderViolationError,
    ReasonCode,
    RowMembershipMismatchError,
    SchemaMismatchError,
    VerificationError,
)
from ltseq_datasets.hashing import (
    compute_row_multiset_digest,
    compute_row_order_digest,
    sha256_file,
)
from ltseq_datasets.manifest import (
    BoundaryStats,
    ColumnSchema,
    SortKeySpec,
    VariantSpec,
)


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


def _as_non_null_bool(arr: pa.Array | pa.ChunkedArray) -> pa.Array:
    """Resolve an Arrow BooleanArray with possible NULLs to a non-null BooleanArray (NULL->False)."""
    filled = pc.fill_null(arr, False)
    if isinstance(filled, pa.ChunkedArray):
        return filled.combine_chunks()
    return filled


def _compare_pair_arrays(
    prev_arr: pa.Array,
    curr_arr: pa.Array,
    *,
    asc: bool,
) -> tuple[pa.Array, pa.Array]:
    """Compare adjacent element pairs under ``nulls_last`` semantics.

    Returns ``(violation_mask, equal_mask)`` as non-null ``pa.bool_()`` arrays.
    Matches DuckDB's ``ORDER BY ... NULLS LAST`` order:
    - ``NULL == NULL``
    - non-NULL before ``NULL`` is in order
    - ``NULL`` before non-NULL is a violation
    - for float32/float64, ``NaN == NaN``; in ASC, ``NaN`` is after ``+inf`` and
      before ``NULL``; in DESC, ``NaN`` comes first (before ``+inf``) and ``NULL``
      is still last
    """
    n = len(curr_arr)
    if n == 0:
        empty = pa.array([], type=pa.bool_())
        return empty, empty

    prev_null = pc.is_null(prev_arr)
    curr_null = pc.is_null(curr_arr)
    both_null = pc.and_(prev_null, curr_null)
    prev_only_null = pc.and_(prev_null, pc.invert(curr_null))
    curr_only_null = pc.and_(pc.invert(prev_null), curr_null)
    neither_null = pc.and_(pc.invert(prev_null), pc.invert(curr_null))

    is_float = pa.types.is_float32(curr_arr.type) or pa.types.is_float64(curr_arr.type)
    if is_float:
        prev_nan = _as_non_null_bool(pc.is_nan(prev_arr))
        curr_nan = _as_non_null_bool(pc.is_nan(curr_arr))
        both_nan = pc.and_(neither_null, pc.and_(prev_nan, curr_nan))
        prev_only_nan = pc.and_(neither_null, pc.and_(prev_nan, pc.invert(curr_nan)))
        curr_only_nan = pc.and_(neither_null, pc.and_(pc.invert(prev_nan), curr_nan))
        comparable = pc.and_(neither_null, pc.and_(pc.invert(prev_nan), pc.invert(curr_nan)))

        raw_viol = pc.less(curr_arr, prev_arr) if asc else pc.greater(curr_arr, prev_arr)
        raw_eq = pc.equal(curr_arr, prev_arr)
        val_viol = pc.and_(comparable, _as_non_null_bool(raw_viol))
        val_eq = pc.and_(comparable, _as_non_null_bool(raw_eq))

        nan_viol = prev_only_nan if asc else curr_only_nan
        violation = pc.or_(prev_only_null, pc.or_(nan_viol, val_viol))
        equal = pc.or_(both_null, pc.or_(both_nan, val_eq))
        # curr_only_null is strictly in order; the opposite NaN transition is strictly in order.
        del curr_only_null
        return _as_non_null_bool(violation), _as_non_null_bool(equal)

    raw_viol = pc.less(curr_arr, prev_arr) if asc else pc.greater(curr_arr, prev_arr)
    raw_eq = pc.equal(curr_arr, prev_arr)
    val_viol = pc.and_(neither_null, _as_non_null_bool(raw_viol))
    val_eq = pc.and_(neither_null, _as_non_null_bool(raw_eq))

    violation = pc.or_(prev_only_null, val_viol)
    equal = pc.or_(both_null, val_eq)
    del curr_only_null
    return _as_non_null_bool(violation), _as_non_null_bool(equal)


def _compound_violation_mask(
    prev_table: pa.Table,
    curr_table: pa.Table,
    keys: Sequence[SortKeySpec],
) -> pa.Array:
    """Compute lexicographic order violations across compound sort keys."""
    n = curr_table.num_rows
    if n == 0:
        return pa.array([], type=pa.bool_())

    violation = pa.array([False] * n, type=pa.bool_())
    tie_prefix = pa.array([True] * n, type=pa.bool_())

    for key in keys:
        prev_col = prev_table.column(key.column).combine_chunks()
        curr_col = curr_table.column(key.column).combine_chunks()
        key_viol, key_eq = _compare_pair_arrays(prev_col, curr_col, asc=(key.direction == "asc"))
        violation = pc.or_(violation, pc.and_(tie_prefix, key_viol))
        tie_prefix = pc.and_(tie_prefix, key_eq)

    return _as_non_null_bool(violation)


def _row_dict(table: pa.Table, idx: int, columns: Sequence[str]) -> dict[str, Any]:
    return {col: table.column(col)[idx].as_py() for col in columns}


def verify_parquet_order(
    path: Path,
    keys: Sequence[SortKeySpec],
    *,
    null_order: str = "nulls_last",
    max_samples: int = 5,
) -> OrderReport:
    """Verify physical sort order of a Parquet file across intra-RG and cross-RG seams."""
    if null_order != "nulls_last":
        raise ValueError(f"Unsupported null_order {null_order!r}; only 'nulls_last' is supported")
    if not keys:
        raise ValueError("At least one sort key must be provided")

    pf = pq.ParquetFile(path)
    available = set(pf.schema_arrow.names)
    # Check missing columns BEFORE any row-count short-circuit so 0-row/1-row files fail.
    missing = tuple(k.column for k in keys if k.column not in available)
    if missing:
        return OrderReport(
            passed=False,
            intra_violations=0,
            seam_violations=0,
            missing_keys=missing,
        )

    key_cols = [k.column for k in keys]
    intra_violations = 0
    seam_violations = 0
    samples: list[OrderViolation] = []
    prev_rg_last: pa.Table | None = None

    for rg_idx in range(pf.num_row_groups):
        rg_table = pf.read_row_group(rg_idx, columns=key_cols).combine_chunks()
        n = rg_table.num_rows
        if n == 0:
            continue

        if prev_rg_last is not None:
            curr_first = rg_table.slice(0, 1)
            seam_mask = _compound_violation_mask(prev_rg_last, curr_first, keys)
            if seam_mask[0].as_py():
                seam_violations += 1
                if len(samples) < max_samples:
                    samples.append(
                        OrderViolation(
                            row_group=-1,
                            row_offset=rg_idx,
                            prev_values=_row_dict(prev_rg_last, 0, key_cols),
                            curr_values=_row_dict(curr_first, 0, key_cols),
                        )
                    )

        if n > 1:
            prev_slice = rg_table.slice(0, n - 1)
            curr_slice = rg_table.slice(1, n - 1)
            viol_mask = _compound_violation_mask(prev_slice, curr_slice, keys)
            count = int(pc.sum(viol_mask).as_py() or 0)
            if count > 0:
                intra_violations += count
                if len(samples) < max_samples:
                    indices = pc.indices_nonzero(viol_mask).to_pylist()
                    for idx in indices[: max_samples - len(samples)]:
                        samples.append(
                            OrderViolation(
                                row_group=rg_idx,
                                row_offset=idx + 1,
                                prev_values=_row_dict(rg_table, idx, key_cols),
                                curr_values=_row_dict(rg_table, idx + 1, key_cols),
                            )
                        )

        prev_rg_last = rg_table.slice(n - 1, 1)

    passed = intra_violations == 0 and seam_violations == 0
    return OrderReport(
        passed=passed,
        intra_violations=intra_violations,
        seam_violations=seam_violations,
        samples=tuple(samples),
    )


def compute_boundary_stats(table_or_path: pa.Table | Path, key_column: str) -> BoundaryStats:
    """Compute exact run-length and boundary-density stats on ``key_column``.

    Consecutive NULLs form a single run; a transition between NULL and non-NULL
    starts a new run.
    """
    if isinstance(table_or_path, Path):
        table = pq.read_table(table_or_path, columns=[key_column])
    else:
        table = table_or_path.select([key_column])

    col = table.column(key_column).combine_chunks()
    row_count = len(col)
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

    arr = col if isinstance(col, pa.Array) else col.chunk(0)
    null_count = arr.null_count
    distinct_values = len(pc.unique(arr))

    if row_count == 1:
        run_starts = [0]
    else:
        prev_arr = arr.slice(0, row_count - 1)
        curr_arr = arr.slice(1, row_count - 1)
        prev_null = pc.is_null(prev_arr)
        curr_null = pc.is_null(curr_arr)
        both_null = pc.and_(prev_null, curr_null)
        neither_null = pc.and_(pc.invert(prev_null), pc.invert(curr_null))

        is_float = pa.types.is_float32(arr.type) or pa.types.is_float64(arr.type)
        if is_float:
            prev_nan = _as_non_null_bool(pc.is_nan(prev_arr))
            curr_nan = _as_non_null_bool(pc.is_nan(curr_arr))
            both_nan = pc.and_(neither_null, pc.and_(prev_nan, curr_nan))
            comparable = pc.and_(neither_null, pc.and_(pc.invert(prev_nan), pc.invert(curr_nan)))
            val_eq = pc.and_(comparable, _as_non_null_bool(pc.equal(prev_arr, curr_arr)))
            same = pc.or_(both_null, pc.or_(both_nan, val_eq))
        else:
            val_eq = pc.and_(neither_null, _as_non_null_bool(pc.equal(prev_arr, curr_arr)))
            same = pc.or_(both_null, val_eq)

        changed = pc.invert(_as_non_null_bool(same))
        change_indices = pc.indices_nonzero(changed).to_pylist()
        run_starts = [0] + [i + 1 for i in change_indices]

    run_count = len(run_starts)
    max_run_length = 0
    for idx in range(run_count):
        start = run_starts[idx]
        end = run_starts[idx + 1] if idx + 1 < run_count else row_count
        length = end - start
        if length > max_run_length:
            max_run_length = length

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


def arrow_schema_to_columns(schema: pa.Schema) -> tuple[ColumnSchema, ...]:
    return tuple(
        ColumnSchema(name=field.name, arrow_type=str(field.type), nullable=field.nullable)
        for field in schema
    )


def verify_variant_file(
    path: Path,
    variant: VariantSpec,
    expected_schema: Sequence[ColumnSchema],
    *,
    is_cached_replay: bool = False,
) -> VariantVerificationResult:
    """Verify a materialized Parquet variant against its manifest specification."""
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
        pf = pq.ParquetFile(path)
        actual_schema = arrow_schema_to_columns(pf.schema_arrow)
        actual_rows = pf.metadata.num_rows
        actual_rgs = pf.num_row_groups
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

    order_report: OrderReport | None = None
    if variant.ordering.mode == "sorted":
        order_report = verify_parquet_order(
            path,
            variant.ordering.keys,
            null_order=variant.ordering.null_order,
        )
        if not order_report.passed:
            raise OrderViolationError(
                f"Physical sort order violation in variant {variant.name!r} at {path}",
                details={"variant": variant.name, "order_report": order_report.to_dict()},
            )

    actual_order_digest = compute_row_order_digest(path)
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

    actual_multiset_digest = compute_row_multiset_digest(path)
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

    boundary_stats = compute_boundary_stats(path, variant.boundary_stats.key_column)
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
