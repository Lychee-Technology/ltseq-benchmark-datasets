"""DuckDB-backed source SQL builders and readers for supported upstream formats."""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path

import duckdb
import pyarrow as pa

from ltseq_datasets.errors import ManifestError, VerificationError
from ltseq_datasets.manifest import SourceFileSpec

GH_ARCHIVE_SCHEMA = pa.schema(
    [
        pa.field("id", pa.int64(), nullable=False),
        pa.field("event_type", pa.string(), nullable=False),
        pa.field("actor_id", pa.int64(), nullable=False),
        pa.field("actor_login", pa.string(), nullable=False),
        pa.field("repo_id", pa.int64(), nullable=False),
        pa.field("repo_name", pa.string(), nullable=False),
        pa.field("org_id", pa.int64(), nullable=True),
        pa.field("org_login", pa.string(), nullable=True),
        pa.field("public", pa.bool_(), nullable=False),
        pa.field("created_at", pa.timestamp("us"), nullable=False),
    ]
)

WIKIMEDIA_PAGEVIEWS_SCHEMA = pa.schema(
    [
        pa.field("hour_ts", pa.timestamp("us"), nullable=False),
        pa.field("domain_code", pa.string(), nullable=False),
        pa.field("page_title", pa.string(), nullable=False),
        pa.field("count_views", pa.int64(), nullable=False),
        pa.field("response_size", pa.int64(), nullable=False),
    ]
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
    bad_count = con.execute(f"SELECT count(*) FROM ({select_sql}) AS _s WHERE {checks}").fetchone()
    if bad_count and bad_count[0] > 0:
        raise VerificationError(
            f"Malformed {source.format} record(s) in {source.source_id!r}: "
            f"{bad_count[0]} row(s) missing required non-null field(s)",
            details={"source_id": source.source_id, "null_required_rows": bad_count[0]},
        )


def read_source_table(source: SourceFileSpec, path: Path) -> pa.Table:
    """Read a verified cached upstream source file into an Arrow table via DuckDB."""
    sql = source_select_sql(source, path)
    con = duckdb.connect()
    try:
        validate_required_columns_sql(con, source, sql)
        tbl = con.execute(sql).to_arrow_table()
    except duckdb.Error as exc:
        raise VerificationError(
            f"Failed to read {source.format} source {source.source_id!r} at {path}: {exc}",
            details={"source_id": source.source_id, "path": str(path), "error": str(exc)},
        ) from exc
    finally:
        con.close()

    if source.format == "gh_archive_ndjson_gz":
        return tbl.cast(GH_ARCHIVE_SCHEMA)
    if source.format == "wikimedia_pageviews_gz":
        return tbl.cast(WIKIMEDIA_PAGEVIEWS_SCHEMA)
    return tbl
