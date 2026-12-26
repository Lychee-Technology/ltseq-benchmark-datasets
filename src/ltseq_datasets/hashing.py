"""Canonical JSON, file, row-order, and row-multiset SHA-256 hashing via DuckDB."""

from __future__ import annotations

import contextlib
import hashlib
import json
import os
import struct
from pathlib import Path
from typing import Any

import duckdb

_DEFAULT_MEM_LIMIT_MB = 4096


def memory_ceiling_bytes() -> int | None:
    """Best-effort detection of cgroup/host available memory ceiling for DuckDB spill sizing."""
    candidates: list[int] = []
    for path in ("/sys/fs/cgroup/memory.max", "/sys/fs/cgroup/memory/memory.limit_in_bytes"):
        with contextlib.suppress(OSError, ValueError):
            raw = Path(path).read_text(encoding="utf-8").strip()
            if raw != "max":
                val = int(raw)
                if val < (1 << 62):
                    candidates.append(val)
    with contextlib.suppress(OSError, ValueError):
        for line in Path("/proc/meminfo").read_text(encoding="utf-8").splitlines():
            if line.startswith("MemAvailable:"):
                kb = int(line.split()[1])
                candidates.append(kb * 1024)
                break
    with contextlib.suppress(OSError, ValueError, AttributeError):
        candidates.append(os.sysconf("SC_PAGE_SIZE") * os.sysconf("SC_PHYS_PAGES"))
    return min(candidates) if candidates else None


def connect_duckdb(
    database: str = ":memory:", config: dict[str, str] | None = None
) -> duckdb.DuckDBPyConnection:
    """Open a DuckDB connection that never draws a progress bar.

    DuckDB turns the bar on when it takes the process for an interactive one, which includes
    ``python -m ltseq_datasets.cli``. The bar goes to stdout and would corrupt ``--json`` reports.
    """
    con = duckdb.connect(database, config=config or {})
    # DuckDB rejects this option in ``connect(config=...)``.
    con.execute("SET enable_progress_bar = false")
    return con


def open_duckdb_spill_con(
    *,
    spill_dir: Path | None = None,
    mem_limit: str | None = None,
    database: Path | str = ":memory:",
) -> duckdb.DuckDBPyConnection:
    """Open a DuckDB connection configured for deterministic ordering and disk spilling."""
    config: dict[str, str] = {"preserve_insertion_order": "true"}
    if spill_dir is not None:
        spill_dir.mkdir(parents=True, exist_ok=True)
        config["temp_directory"] = str(spill_dir)
    if mem_limit:
        config["memory_limit"] = mem_limit
    else:
        ceiling = memory_ceiling_bytes()
        if ceiling is not None:
            limit_mb = min(_DEFAULT_MEM_LIMIT_MB, max(1, int(ceiling * 0.6 / (1024**2))))
        else:
            limit_mb = _DEFAULT_MEM_LIMIT_MB
        config["memory_limit"] = f"{limit_mb}MB"
    return connect_duckdb(str(database), config)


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


def _canonical_col_expr(name: str, arrow_type: str) -> str:
    """Build a canonical DuckDB SQL string expression for one column value."""
    from ltseq_datasets.readers import sql_quote_ident

    ident = sql_quote_ident(name)
    t = arrow_type.lower()
    if t in ("double", "float", "float32", "float64"):
        return (
            f"(CASE WHEN {ident} IS NULL THEN 'N' "
            f"WHEN isnan({ident}) THEN 'V:NaN' "
            f"WHEN {ident} = 0.0 THEN 'V:0.0' "
            f"ELSE 'V:' || CAST({ident} AS VARCHAR) END)"
        )
    if t in ("string", "large_string", "utf8"):
        return (
            f"(CASE WHEN {ident} IS NULL THEN 'N' "
            f"ELSE 'V:' || CAST(strlen({ident}) AS VARCHAR) || ':' || {ident} END)"
        )
    if t in ("binary", "large_binary"):
        return (
            f"(CASE WHEN {ident} IS NULL THEN 'N' "
            f"ELSE 'V:' || CAST(octet_length({ident}) AS VARCHAR) || ':' || hex({ident}) END)"
        )
    return f"(CASE WHEN {ident} IS NULL THEN 'N' ELSE 'V:' || CAST({ident} AS VARCHAR) END)"


def _hash_schema(hasher: hashlib._Hash, schema: tuple[Any, ...]) -> None:
    schema_desc = [
        {"name": col.name, "arrow_type": col.arrow_type, "nullable": col.nullable} for col in schema
    ]
    raw = canonical_json_bytes(schema_desc)
    hasher.update(struct.pack("<Q", len(raw)))
    hasher.update(raw)


def _stream_row_digest(
    path: Path,
    *,
    sort_hashes: bool,
    batch_size: int = 65_536,
    spill_dir: Path | None = None,
    mem_limit: str | None = None,
) -> str:
    """Stream per-row SHA-256 hashes from DuckDB and hash exact ``batch_size`` blocks in Python."""
    from ltseq_datasets.readers import read_parquet_metadata, sql_quote_str

    if batch_size < 1:
        raise ValueError("batch_size must be >= 1")

    num_rows, _, _, schema = read_parquet_metadata(path)
    hasher = hashlib.sha256()
    _hash_schema(hasher, schema)
    if num_rows == 0:
        hasher.update(struct.pack("<Q", 0))
        return hasher.hexdigest()

    row_expr = " || '|' || ".join(_canonical_col_expr(c.name, c.arrow_type) for c in schema)
    qpath = sql_quote_str(str(path))
    order_clause = " ORDER BY __h ASC" if sort_hashes else ""
    sql = f"SELECT sha256({row_expr}) AS __h FROM read_parquet({qpath}){order_clause}"
    con = open_duckdb_spill_con(spill_dir=spill_dir, mem_limit=mem_limit)
    try:
        cur = con.execute(sql)
        buf: list[str] = []
        while True:
            rows = cur.fetchmany(batch_size - len(buf))
            if not rows:
                break
            buf.extend(row[0] for row in rows)
            if len(buf) == batch_size:
                block_hash = hashlib.sha256("".join(buf).encode("ascii")).hexdigest()
                hasher.update(block_hash.encode("ascii"))
                buf.clear()
        if buf:
            block_hash = hashlib.sha256("".join(buf).encode("ascii")).hexdigest()
            hasher.update(block_hash.encode("ascii"))
    finally:
        con.close()

    hasher.update(struct.pack("<Q", num_rows))
    return hasher.hexdigest()


def compute_row_order_digest(
    path: Path,
    *,
    batch_size: int = 65_536,
    spill_dir: Path | None = None,
    mem_limit: str | None = None,
) -> str:
    """Compute a deterministic, order-sensitive SHA-256 digest of schema and rows via DuckDB.

    Streams canonical per-row SHA-256 hashes from DuckDB and hashes them in
    Python in exact ``batch_size`` row blocks independent of Parquet row-group
    boundaries or compression settings, avoiding in-memory ``string_agg`` growth.
    Normalizes ``-0.0`` to ``+0.0`` and all ``NaN`` bit patterns to a single
    canonical ``NaN``.
    """
    return _stream_row_digest(
        path,
        sort_hashes=False,
        batch_size=batch_size,
        spill_dir=spill_dir,
        mem_limit=mem_limit,
    )


def compute_row_multiset_digest(
    path: Path,
    *,
    batch_size: int = 65_536,
    spill_dir: Path | None = None,
    mem_limit: str | None = None,
) -> str:
    """Compute an exact, order-independent, multiplicity-preserving row digest via DuckDB.

    Computes a canonical per-row SHA-256 hash (normalizing ``-0.0`` and ``NaN``),
    sorts all row hashes ascending in DuckDB (out-of-core spill-safe), streams
    the sorted hashes, chunks into exact ``batch_size`` blocks in Python, and
    hashes the ordered block digests with schema.
    """
    return _stream_row_digest(
        path,
        sort_hashes=True,
        batch_size=batch_size,
        spill_dir=spill_dir,
        mem_limit=mem_limit,
    )
