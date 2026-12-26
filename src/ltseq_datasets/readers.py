"""Pure DuckDB source SQL builders, metadata inspection, and readers."""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import duckdb

from ltseq_datasets.errors import ManifestError, VerificationError
from ltseq_datasets.hashing import connect_duckdb
from ltseq_datasets.manifest import ColumnSchema, SourceFileSpec

GH_ARCHIVE_COLUMNS: tuple[ColumnSchema, ...] = (
    ColumnSchema("id", "int64", False),
    ColumnSchema("event_type", "string", False),
    ColumnSchema("actor_id", "int64", False),
    ColumnSchema("actor_login", "string", False),
    ColumnSchema("repo_id", "int64", False),
    ColumnSchema("repo_name", "string", False),
    ColumnSchema("org_id", "int64", True),
    ColumnSchema("org_login", "string", True),
    ColumnSchema("public", "bool", False),
    ColumnSchema("created_at", "timestamp[us]", False),
)

WIKIMEDIA_PAGEVIEWS_COLUMNS: tuple[ColumnSchema, ...] = (
    ColumnSchema("hour_ts", "timestamp[us]", False),
    ColumnSchema("domain_code", "string", False),
    ColumnSchema("page_title", "string", False),
    ColumnSchema("count_views", "int64", False),
    ColumnSchema("response_size", "int64", False),
)

_GH_REQUIRED_COLS = (
    "id",
    "event_type",
    "actor_id",
    "actor_login",
    "repo_id",
    "repo_name",
    "public",
    "created_at",
)
_WM_REQUIRED_COLS = ("hour_ts", "domain_code", "page_title", "count_views", "response_size")

_DUCKDB_TO_ARROW_TYPE = {
    "BIGINT": "int64",
    "INT8": "int64",
    "INTEGER": "int32",
    "INT4": "int32",
    "SMALLINT": "int16",
    "INT2": "int16",
    "TINYINT": "int8",
    "INT1": "int8",
    "UBIGINT": "uint64",
    "UINTEGER": "uint32",
    "USMALLINT": "uint16",
    "UTINYINT": "uint8",
    "DOUBLE": "double",
    "FLOAT8": "double",
    "FLOAT": "float",
    "FLOAT4": "float",
    "VARCHAR": "string",
    "TEXT": "string",
    "BOOLEAN": "bool",
    "BOOL": "bool",
    "TIMESTAMP": "timestamp[us]",
    "TIMESTAMP_US": "timestamp[us]",
    "TIMESTAMP_NS": "timestamp[ns]",
    "TIMESTAMP_MS": "timestamp[ms]",
    "TIMESTAMP_S": "timestamp[s]",
    "DATE": "date32",
    "BLOB": "binary",
    "BYTEA": "binary",
    "SQLNULL": "null",
}


def duckdb_type_to_arrow_type(duckdb_type: str) -> str:
    """Map a DuckDB SQL type name to its canonical Arrow-style type string."""
    upper = duckdb_type.strip().upper()
    return _DUCKDB_TO_ARROW_TYPE.get(upper, upper.lower())


def sql_quote_str(value: str) -> str:
    """Safely single-quote a SQL string literal for DuckDB."""
    return "'" + value.replace("'", "''") + "'"


def sql_quote_ident(name: str) -> str:
    """Safely double-quote a SQL identifier for DuckDB."""
    return '"' + name.replace('"', '""') + '"'


def _normalize_iso_utc(value: str) -> str:
    dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if dt.tzinfo is None:
        raise ValueError(f"Timestamp must include timezone offset: {value!r}")
    return dt.astimezone(UTC).strftime("%Y-%m-%d %H:%M:%S.%f")


def read_parquet_metadata(path: Path) -> tuple[int, int, str, tuple[ColumnSchema, ...]]:
    """Read ``(num_rows, num_row_groups, created_by, schema)`` from a Parquet file via DuckDB."""
    qpath = sql_quote_str(str(path))
    con = connect_duckdb()
    try:
        meta_rows = con.sql(
            f"SELECT num_rows, num_row_groups, created_by FROM parquet_file_metadata({qpath})"
        ).fetchall()
        num_rows = int(meta_rows[0][0])
        num_row_groups = int(meta_rows[0][1])
        created_by = str(meta_rows[0][2] or "")

        desc_rows = con.sql(f"DESCRIBE SELECT * FROM read_parquet({qpath})").fetchall()
        schema_rows = con.sql(
            f"SELECT name, repetition_type FROM parquet_schema({qpath}) WHERE num_children IS NULL"
        ).fetchall()
        rep_by_name = {str(name): str(rep) for name, rep in schema_rows}

        columns = tuple(
            ColumnSchema(
                name=str(row[0]),
                arrow_type=duckdb_type_to_arrow_type(str(row[1])),
                nullable=(rep_by_name.get(str(row[0]), "OPTIONAL") != "REQUIRED"),
            )
            for row in desc_rows
        )
        return num_rows, num_row_groups, created_by, columns
    finally:
        con.close()


def source_select_sql(source: SourceFileSpec, path: Path) -> str:
    """Return a DuckDB ``SELECT`` query reading a verified upstream source file."""
    quoted_path = sql_quote_str(str(path))
    if source.format == "parquet":
        return f"SELECT * FROM read_parquet({quoted_path})"

    if source.format == "gh_archive_ndjson_gz":
        return (
            "SELECT "
            "CAST(id AS BIGINT) AS id, "
            "type AS event_type, "
            "CAST(actor.id AS BIGINT) AS actor_id, "
            "actor.login AS actor_login, "
            "CAST(repo.id AS BIGINT) AS repo_id, "
            "repo.name AS repo_name, "
            "CAST(org.id AS BIGINT) AS org_id, "
            "org.login AS org_login, "
            "public, "
            "CAST(strptime(created_at, '%Y-%m-%dT%H:%M:%SZ') AS TIMESTAMP) AS created_at "
            f"FROM read_json({quoted_path}, "
            "format='newline_delimited', "
            "columns={"
            "'id': 'VARCHAR', "
            "'type': 'VARCHAR', "
            "'actor': 'STRUCT(id BIGINT, login VARCHAR)', "
            "'repo': 'STRUCT(id BIGINT, name VARCHAR)', "
            "'org': 'STRUCT(id BIGINT, login VARCHAR)', "
            "'public': 'BOOLEAN', "
            "'created_at': 'VARCHAR'"
            "}, "
            "ignore_errors=false)"
        )

    if source.format == "wikimedia_pageviews_gz":
        if not source.source_timestamp:
            raise ManifestError(
                f"source_timestamp is required for wikimedia_pageviews_gz source {source.source_id!r}"
            )
        try:
            ts_literal = _normalize_iso_utc(source.source_timestamp)
        except ValueError as exc:
            raise ManifestError(
                f"Invalid source_timestamp {source.source_timestamp!r} for {source.source_id!r}: {exc}"
            ) from exc
        return (
            "SELECT "
            f"CAST({sql_quote_str(ts_literal)} AS TIMESTAMP) AS hour_ts, "
            "column0 AS domain_code, "
            "column1 AS page_title, "
            "column2 AS count_views, "
            "column3 AS response_size "
            f"FROM read_csv({quoted_path}, "
            "delim=' ', "
            "quote='', "
            "escape='', "
            "header=false, "
            "auto_detect=false, "
            "strict_mode=true, "
            "nullstr='', "
            "columns={"
            "'column0': 'VARCHAR', "
            "'column1': 'VARCHAR', "
            "'column2': 'BIGINT', "
            "'column3': 'BIGINT'"
            "})"
        )

    raise ManifestError(
        f"Unsupported source format {source.format!r} for source {source.source_id!r}",
        details={"source_id": source.source_id, "format": source.format},
    )


def validate_required_columns_sql(
    con: duckdb.DuckDBPyConnection,
    source: SourceFileSpec,
    select_sql: str,
) -> None:
    """Validate that required non-nullable fields contain no NULLs for structured formats."""
    if source.format == "gh_archive_ndjson_gz":
        req_cols = _GH_REQUIRED_COLS
    elif source.format == "wikimedia_pageviews_gz":
        req_cols = _WM_REQUIRED_COLS
    else:
        return
    checks = " OR ".join(f"{sql_quote_ident(col)} IS NULL" for col in req_cols)
    rows = con.sql(f"SELECT count(*) FROM ({select_sql}) AS _s WHERE {checks}").fetchall()
    if rows and rows[0][0] > 0:
        raise VerificationError(
            f"Malformed {source.format} record(s) in {source.source_id!r}: "
            f"{rows[0][0]} row(s) missing required non-null field(s)",
            details={"source_id": source.source_id, "null_required_rows": rows[0][0]},
        )


def read_source_rows(
    source: SourceFileSpec, path: Path
) -> tuple[tuple[ColumnSchema, ...], list[tuple[Any, ...]]]:
    """Read a verified cached upstream source file into ``(schema, rows)`` via DuckDB."""
    sql = source_select_sql(source, path)
    con = connect_duckdb()
    try:
        validate_required_columns_sql(con, source, sql)
        rel = con.sql(sql)
        rows = rel.fetchall()
        if source.format == "gh_archive_ndjson_gz":
            schema = GH_ARCHIVE_COLUMNS
        elif source.format == "wikimedia_pageviews_gz":
            schema = WIKIMEDIA_PAGEVIEWS_COLUMNS
        else:
            schema = tuple(
                ColumnSchema(
                    name=name,
                    arrow_type=duckdb_type_to_arrow_type(str(dtype)),
                    nullable=True,
                )
                for name, dtype in zip(rel.columns, rel.types, strict=True)
            )
        return schema, rows
    except duckdb.Error as exc:
        raise VerificationError(
            f"Failed to read {source.format} source {source.source_id!r} at {path}: {exc}",
            details={"source_id": source.source_id, "path": str(path), "error": str(exc)},
        ) from exc
    finally:
        con.close()
