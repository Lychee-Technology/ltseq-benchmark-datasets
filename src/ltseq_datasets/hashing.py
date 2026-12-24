"""Canonical JSON, file, row-order, and row-multiset SHA-256 hashing."""

from __future__ import annotations

import hashlib
import json
import struct
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

_CANONICAL_NAN_F64_BYTES = struct.pack("<Q", 0x7FF8000000000000)
_CANONICAL_NAN_F32_BYTES = struct.pack("<I", 0x7FC00000)
_CANONICAL_NAN_F64 = struct.unpack("<d", _CANONICAL_NAN_F64_BYTES)[0]
_CANONICAL_NAN_F32 = struct.unpack("<f", _CANONICAL_NAN_F32_BYTES)[0]


def sha256_file(path: Path, chunk_size: int = 1024 * 1024) -> tuple[str, int]:
    """Compute SHA-256 hex digest and total byte size of a file on disk."""
    h = hashlib.sha256()
    total = 0
    with path.open("rb") as f:
        while True:
            chunk = f.read(chunk_size)
            if not chunk:
                break
            h.update(chunk)
            total += len(chunk)
    return h.hexdigest(), total


def canonical_json_bytes(obj: Any) -> bytes:
    """Serialize a JSON value deterministically (sorted keys, compact separators, UTF-8)."""
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode(
        "utf-8"
    )


def canonical_manifest_digest(obj: Any) -> str:
    """Return the SHA-256 hex digest of a JSON object's canonical representation."""
    return hashlib.sha256(canonical_json_bytes(obj)).hexdigest()


def _canonicalize_float_array(arr: pa.Array) -> pa.Array:
    """Normalize -0.0 to +0.0 and all NaN bit patterns to one canonical quiet NaN."""
    if not (pa.types.is_float32(arr.type) or pa.types.is_float64(arr.type)):
        return arr
    if len(arr) == 0:
        return arr
    if pa.types.is_float64(arr.type):
        zero_scalar = pa.scalar(0.0, type=pa.float64())
        nan_scalar = pa.scalar(_CANONICAL_NAN_F64, type=pa.float64())
    else:
        zero_scalar = pa.scalar(0.0, type=pa.float32())
        nan_scalar = pa.scalar(_CANONICAL_NAN_F32, type=pa.float32())

    # Replace -0.0 (and +0.0) with canonical +0.0 while keeping NULLs intact.
    is_zero = pc.fill_null(pc.equal(arr, zero_scalar), False)
    arr = pc.if_else(is_zero, zero_scalar, arr)

    # Replace all NaN bit patterns with one canonical quiet NaN while keeping NULLs intact.
    is_nan = pc.fill_null(pc.is_nan(arr), False)
    arr = pc.if_else(is_nan, nan_scalar, arr)
    return arr


def _canonicalize_table_floats(table: pa.Table) -> pa.Table:
    """Return a table with float32/float64 columns canonicalized (-0.0/+0.0 and NaN)."""
    new_cols: list[pa.ChunkedArray | pa.Array] = []
    changed = False
    for i, field in enumerate(table.schema):
        col = table.column(i)
        if pa.types.is_float32(field.type) or pa.types.is_float64(field.type):
            chunks = [_canonicalize_float_array(c) for c in col.chunks]
            new_cols.append(pa.chunked_array(chunks, type=field.type))
            changed = True
        else:
            new_cols.append(col)
    if not changed:
        return table
    return pa.Table.from_arrays(new_cols, schema=table.schema)


def _repack_validity_bitmap(arr: pa.Array) -> bytes:
    """Repack an Arrow array's validity bitmap starting at bit offset 0 with trailing bits zeroed."""
    n = len(arr)
    nbytes = (n + 7) // 8
    if n == 0:
        return b""
    if arr.null_count == 0:
        out = bytearray(b"\xff" * nbytes)
        rem = n % 8
        if rem:
            out[-1] = (1 << rem) - 1
        return bytes(out)
    if arr.null_count == n:
        return b"\x00" * nbytes

    buf = arr.buffers()[0]
    if buf is None:
        out = bytearray(b"\xff" * nbytes)
        rem = n % 8
        if rem:
            out[-1] = (1 << rem) - 1
        return bytes(out)

    raw = memoryview(buf)
    offset = arr.offset
    bit_shift = offset % 8
    byte_start = offset // 8

    out = bytearray(nbytes)
    if bit_shift == 0:
        out[:] = raw[byte_start : byte_start + nbytes]
    else:
        for i in range(nbytes):
            lo = raw[byte_start + i] >> bit_shift
            hi = 0
            if byte_start + i + 1 < len(raw):
                hi = (raw[byte_start + i + 1] << (8 - bit_shift)) & 0xFF
            out[i] = lo | hi

    rem = n % 8
    if rem:
        out[-1] &= (1 << rem) - 1
    return bytes(out)


def _zero_null_slots_fixed(arr: pa.Array, item_size: int, raw_bytes: memoryview) -> bytes:
    """Return raw fixed-width buffer slice starting at element 0 with NULL slots zeroed."""
    n = len(arr)
    byte_len = n * item_size
    start = arr.offset * item_size
    sliced = raw_bytes[start : start + byte_len]
    if arr.null_count == 0:
        return sliced.tobytes()
    out = bytearray(sliced)
    if arr.null_count == n:
        return b"\x00" * byte_len
    is_null = pc.is_null(arr).to_pylist()
    zero = b"\x00" * item_size
    for idx, null_flag in enumerate(is_null):
        if null_flag:
            pos = idx * item_size
            out[pos : pos + item_size] = zero
    return bytes(out)


def _hash_array(hasher: hashlib._Hash, arr: pa.Array) -> None:
    """Feed an Arrow array's canonical type, length, validity, and values into *hasher*."""
    n = len(arr)
    hasher.update(struct.pack("<QQ", n, arr.null_count))
    hasher.update(_repack_validity_bitmap(arr))
    if n == 0:
        return

    dtype = arr.type
    if pa.types.is_null(dtype):
        return

    if pa.types.is_dictionary(dtype):
        _hash_array(hasher, arr.dictionary_decode())
        return

    if pa.types.is_boolean(dtype):
        # Repack boolean values identically to validity bitmap, zeroing NULL slots.
        buf = arr.buffers()[1]
        if buf is None:
            return
        nbytes = (n + 7) // 8
        raw = memoryview(buf)
        offset = arr.offset
        bit_shift = offset % 8
        byte_start = offset // 8
        out = bytearray(nbytes)
        if bit_shift == 0:
            out[:] = raw[byte_start : byte_start + nbytes]
        else:
            for i in range(nbytes):
                lo = raw[byte_start + i] >> bit_shift
                hi = 0
                if byte_start + i + 1 < len(raw):
                    hi = (raw[byte_start + i + 1] << (8 - bit_shift)) & 0xFF
                out[i] = lo | hi
        rem = n % 8
        if rem:
            out[-1] &= (1 << rem) - 1
        if arr.null_count > 0:
            validity = _repack_validity_bitmap(arr)
            for i in range(nbytes):
                out[i] &= validity[i]
        hasher.update(out)
        return

    if pa.types.is_float32(dtype) or pa.types.is_float64(dtype):
        arr = _canonicalize_float_array(arr)
        buf = arr.buffers()[1]
        if buf is None:
            return
        hasher.update(_zero_null_slots_fixed(arr, dtype.byte_width, memoryview(buf)))
        return

    if pa.types.is_fixed_width(dtype) and not pa.types.is_decimal(dtype):
        buf = arr.buffers()[1]
        if buf is None:
            return
        hasher.update(_zero_null_slots_fixed(arr, dtype.byte_width, memoryview(buf)))
        return

    if pa.types.is_decimal(dtype):
        buf = arr.buffers()[1]
        if buf is None:
            return
        hasher.update(_zero_null_slots_fixed(arr, dtype.byte_width, memoryview(buf)))
        return

    if (
        pa.types.is_string(dtype)
        or pa.types.is_binary(dtype)
        or pa.types.is_large_string(dtype)
        or pa.types.is_large_binary(dtype)
    ):
        offsets_buf = arr.buffers()[1]
        data_buf = arr.buffers()[2]
        if offsets_buf is None:
            return
        is_large = pa.types.is_large_string(dtype) or pa.types.is_large_binary(dtype)
        offset_fmt = "q" if is_large else "i"
        offsets_view = memoryview(offsets_buf).cast(offset_fmt)
        start_idx = arr.offset
        raw_data = memoryview(data_buf) if data_buf is not None else memoryview(b"")

        # Hash per-element length (0 for null) and concatenated non-null payload bytes.
        lengths = bytearray()
        payload = bytearray()
        if arr.null_count == 0:
            for i in range(start_idx, start_idx + n):
                s = offsets_view[i]
                e = offsets_view[i + 1]
                lengths += struct.pack("<Q", e - s)
            base_s = offsets_view[start_idx]
            base_e = offsets_view[start_idx + n]
            payload += raw_data[base_s:base_e]
        else:
            is_null = pc.is_null(arr).to_pylist()
            for j, null_flag in enumerate(is_null):
                if null_flag:
                    lengths += struct.pack("<Q", 0)
                else:
                    s = offsets_view[start_idx + j]
                    e = offsets_view[start_idx + j + 1]
                    lengths += struct.pack("<Q", e - s)
                    payload += raw_data[s:e]
        hasher.update(lengths)
        hasher.update(struct.pack("<Q", len(payload)))
        hasher.update(payload)
        return

    # Fallback for nested/other Arrow types: canonical IPC-free Python representation.
    encoded = json.dumps(arr.to_pylist(), separators=(",", ":"), default=str).encode("utf-8")
    hasher.update(struct.pack("<Q", len(encoded)))
    hasher.update(encoded)


def _hash_schema(hasher: hashlib._Hash, schema: pa.Schema) -> None:
    schema_desc = [
        {"name": field.name, "arrow_type": str(field.type), "nullable": field.nullable}
        for field in schema
    ]
    raw = canonical_json_bytes(schema_desc)
    hasher.update(struct.pack("<Q", len(raw)))
    hasher.update(raw)


def compute_row_order_digest(table_or_path: pa.Table | Path, batch_size: int = 65_536) -> str:
    """Compute a deterministic, order-sensitive SHA-256 digest of schema and rows.

    Always hashes in canonical ``batch_size`` row slices regardless of input
    Parquet row-group or Arrow chunk boundaries.
    """
    hasher = hashlib.sha256()
    if isinstance(table_or_path, Path):
        pf = pq.ParquetFile(table_or_path)
        _hash_schema(hasher, pf.schema_arrow)
        total_rows = 0
        pending: list[pa.Table] = []
        pending_rows = 0

        def _flush_table(tbl: pa.Table) -> None:
            combined = tbl.combine_chunks()
            for col_idx in range(combined.num_columns):
                _hash_array(hasher, combined.column(col_idx).chunk(0))

        for batch in pf.iter_batches(batch_size=batch_size):
            if batch.num_rows == 0:
                continue
            pending.append(pa.Table.from_batches([batch], schema=pf.schema_arrow))
            pending_rows += batch.num_rows
            while pending_rows >= batch_size:
                merged = pending[0] if len(pending) == 1 else pa.concat_tables(pending)
                _flush_table(merged.slice(0, batch_size))
                total_rows += batch_size
                remainder = merged.slice(batch_size)
                pending = [remainder] if remainder.num_rows > 0 else []
                pending_rows = remainder.num_rows

        if pending_rows > 0:
            merged = pending[0] if len(pending) == 1 else pa.concat_tables(pending)
            _flush_table(merged)
            total_rows += pending_rows

        hasher.update(struct.pack("<Q", total_rows))
        return hasher.hexdigest()

    table = table_or_path
    _hash_schema(hasher, table.schema)
    total_rows = table.num_rows
    for offset in range(0, total_rows, batch_size):
        sliced = table.slice(offset, batch_size).combine_chunks()
        for col_idx in range(sliced.num_columns):
            _hash_array(hasher, sliced.column(col_idx).chunk(0))
    hasher.update(struct.pack("<Q", total_rows))
    return hasher.hexdigest()


def compute_row_multiset_digest(table_or_path: pa.Table | Path, batch_size: int = 65_536) -> str:
    """Compute an exact, order-independent, multiplicity-preserving row digest.

    Normalizes float -0.0/+0.0 and NaN payloads, sorts by every column ascending
    with nulls placed last, then computes :func:`compute_row_order_digest`.
    """
    table = pq.read_table(table_or_path) if isinstance(table_or_path, Path) else table_or_path
    table = _canonicalize_table_floats(table)
    if table.num_rows > 1:
        # Use PyArrow 3-tuple (col, order, null_placement) to avoid the
        # deprecated SortOptions(null_placement=...) kwarg in PyArrow >= 25.
        sort_keys = [(name, "ascending", "at_end") for name in table.schema.names]
        indices = pc.sort_indices(table, sort_keys=sort_keys)
        table = table.take(indices)
    return compute_row_order_digest(table, batch_size=batch_size)
