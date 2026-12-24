"""Streaming readers converting supported upstream source formats to canonical Arrow tables."""

from __future__ import annotations

import gzip
import json
from datetime import UTC, datetime
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from ltseq_datasets.errors import ManifestError, VerificationError
from ltseq_datasets.manifest import SourceFileSpec

_EPOCH_UTC = datetime(1970, 1, 1, tzinfo=UTC)
_BATCH_ROWS = 250_000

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


def _iso_utc_to_epoch_us(value: str) -> int:
    """Convert an ISO-8601 UTC timestamp string to exact integer microseconds since epoch."""
    dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if dt.tzinfo is None:
        raise ValueError(f"Timestamp must include timezone offset: {value!r}")
    delta = dt.astimezone(UTC) - _EPOCH_UTC
    return (delta.days * 86_400 + delta.seconds) * 1_000_000 + delta.microseconds


def _read_gh_archive_ndjson_gz(path: Path, source: SourceFileSpec) -> pa.Table:
    """Read a GH Archive ``.json.gz`` file into the 10-column metadata-only schema.

    Omits ``payload`` (code snippets, commit messages, and emails) to avoid
    third-party content licensing and personal-data exposure.
    """
    batches: list[pa.RecordBatch] = []

    ids: list[int] = []
    event_types: list[str] = []
    actor_ids: list[int] = []
    actor_logins: list[str] = []
    repo_ids: list[int] = []
    repo_names: list[str] = []
    org_ids: list[int | None] = []
    org_logins: list[str | None] = []
    publics: list[bool] = []
    created_ats: list[int] = []

    def _flush() -> None:
        batches.append(
            pa.RecordBatch.from_arrays(
                [
                    pa.array(ids, type=pa.int64()),
                    pa.array(event_types, type=pa.string()),
                    pa.array(actor_ids, type=pa.int64()),
                    pa.array(actor_logins, type=pa.string()),
                    pa.array(repo_ids, type=pa.int64()),
                    pa.array(repo_names, type=pa.string()),
                    pa.array(org_ids, type=pa.int64()),
                    pa.array(org_logins, type=pa.string()),
                    pa.array(publics, type=pa.bool_()),
                    pa.array(created_ats, type=pa.timestamp("us")),
                ],
                schema=GH_ARCHIVE_SCHEMA,
            )
        )
        ids.clear()
        event_types.clear()
        actor_ids.clear()
        actor_logins.clear()
        repo_ids.clear()
        repo_names.clear()
        org_ids.clear()
        org_logins.clear()
        publics.clear()
        created_ats.clear()

    try:
        with gzip.open(path, "rb") as gz:
            for line_no, raw_line in enumerate(gz, start=1):
                if not raw_line.strip():
                    continue
                try:
                    ev = json.loads(raw_line)
                    actor = ev["actor"]
                    repo = ev["repo"]
                    org = ev.get("org")
                    ids.append(int(ev["id"]))
                    event_types.append(str(ev["type"]))
                    actor_ids.append(int(actor["id"]))
                    actor_logins.append(str(actor["login"]))
                    repo_ids.append(int(repo["id"]))
                    repo_names.append(str(repo["name"]))
                    if org is None:
                        org_ids.append(None)
                        org_logins.append(None)
                    else:
                        org_ids.append(int(org["id"]))
                        org_logins.append(str(org["login"]))
                    publics.append(bool(ev["public"]))
                    created_ats.append(_iso_utc_to_epoch_us(str(ev["created_at"])))
                except (KeyError, TypeError, ValueError, json.JSONDecodeError) as exc:
                    raise VerificationError(
                        f"Malformed GH Archive record in {source.source_id!r} at line {line_no}: {exc}",
                        details={"source_id": source.source_id, "line": line_no, "path": str(path)},
                    ) from exc

                if len(ids) >= _BATCH_ROWS:
                    _flush()
    except OSError as exc:
        raise VerificationError(
            f"Failed to decompress GH Archive file {path}: {exc}",
            details={"source_id": source.source_id, "path": str(path)},
        ) from exc

    if ids:
        _flush()
    if not batches:
        return GH_ARCHIVE_SCHEMA.empty_table()
    return pa.Table.from_batches(batches, schema=GH_ARCHIVE_SCHEMA)


def _read_wikimedia_pageviews_gz(path: Path, source: SourceFileSpec) -> pa.Table:
    """Read a Wikimedia hourly pageviews ``.gz`` file into the 5-column Arrow schema."""
    if not source.source_timestamp:
        raise ManifestError(
            f"source_timestamp is required for wikimedia_pageviews_gz source {source.source_id!r}"
        )
    try:
        hour_ts_us = _iso_utc_to_epoch_us(source.source_timestamp)
    except ValueError as exc:
        raise ManifestError(
            f"Invalid source_timestamp {source.source_timestamp!r} for {source.source_id!r}: {exc}"
        ) from exc

    batches: list[pa.RecordBatch] = []
    domains: list[str] = []
    titles: list[str] = []
    views: list[int] = []
    sizes: list[int] = []

    def _flush() -> None:
        n = len(domains)
        batches.append(
            pa.RecordBatch.from_arrays(
                [
                    pa.array([hour_ts_us] * n, type=pa.timestamp("us")),
                    pa.array(domains, type=pa.string()),
                    pa.array(titles, type=pa.string()),
                    pa.array(views, type=pa.int64()),
                    pa.array(sizes, type=pa.int64()),
                ],
                schema=WIKIMEDIA_PAGEVIEWS_SCHEMA,
            )
        )
        domains.clear()
        titles.clear()
        views.clear()
        sizes.clear()

    try:
        with gzip.open(path, "rb") as gz:
            for line_no, raw_line in enumerate(gz, start=1):
                stripped = raw_line.rstrip(b"\r\n")
                if not stripped:
                    continue
                try:
                    text = stripped.decode("utf-8")
                    parts = text.split(" ")
                    if len(parts) != 4:
                        raise ValueError(f"expected 4 space-separated fields, got {len(parts)}")
                    domains.append(parts[0])
                    titles.append(parts[1])
                    views.append(int(parts[2]))
                    sizes.append(int(parts[3]))
                except (UnicodeDecodeError, ValueError) as exc:
                    raise VerificationError(
                        f"Malformed Wikimedia pageviews record in {source.source_id!r} at line {line_no}: {exc}",
                        details={"source_id": source.source_id, "line": line_no, "path": str(path)},
                    ) from exc

                if len(domains) >= _BATCH_ROWS:
                    _flush()
    except OSError as exc:
        raise VerificationError(
            f"Failed to decompress Wikimedia pageviews file {path}: {exc}",
            details={"source_id": source.source_id, "path": str(path)},
        ) from exc

    if domains:
        _flush()
    if not batches:
        return WIKIMEDIA_PAGEVIEWS_SCHEMA.empty_table()
    return pa.Table.from_batches(batches, schema=WIKIMEDIA_PAGEVIEWS_SCHEMA)


def read_source_table(source: SourceFileSpec, path: Path) -> pa.Table:
    """Read a verified cached upstream source file into an Arrow table."""
    if source.format == "parquet":
        return pq.read_table(path)
    if source.format == "gh_archive_ndjson_gz":
        return _read_gh_archive_ndjson_gz(path, source)
    if source.format == "wikimedia_pageviews_gz":
        return _read_wikimedia_pageviews_gz(path, source)
    raise ManifestError(
        f"Unsupported source format {source.format!r} for source {source.source_id!r}",
        details={"source_id": source.source_id, "format": source.format},
    )
