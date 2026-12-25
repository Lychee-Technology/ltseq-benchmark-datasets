"""Tests for deterministic Option 1A GH Archive pseudonymization."""

from __future__ import annotations

import gzip
import json
import re
from pathlib import Path

import duckdb

from ltseq_datasets import (
    AnonymizationSpec,
    OrderingSpec,
    PhysicalLayoutSpec,
    SelectionSpec,
    SortKeySpec,
    SourceFileSpec,
    compute_row_multiset_digest,
    compute_row_order_digest,
    materialize_variant_with_duckdb,
    sha256_file,
)


def _write_gh_gz(path: Path, events: list[dict]) -> SourceFileSpec:
    payload = ("\n".join(json.dumps(e) for e in events) + "\n").encode("utf-8")
    with gzip.open(path, "wb") as gz:
        gz.write(payload)
    sha, size = sha256_file(path)
    return SourceFileSpec(
        source_id=path.stem,
        filename=path.name,
        url=f"https://example.invalid/{path.name}",
        revision="test",
        size_bytes=size,
        sha256=sha,
        format="gh_archive_ndjson_gz",
        source_timestamp="2024-01-15T12:00:00Z",
    )


def test_gh_archive_option_1a_pseudonymization_is_deterministic_and_pii_free(
    tmp_path: Path,
) -> None:
    events_h1 = [
        {
            "id": "34857390001",
            "type": "PushEvent",
            "actor": {"id": 12345, "login": "alice-real"},
            "repo": {"id": 9901, "name": "acme-org/secret-proj-a"},
            "org": {"id": 777, "login": "acme-org"},
            "public": True,
            "created_at": "2024-01-15T12:00:01Z",
            "payload": {"commits": [{"message": "should be stripped"}]},
        },
        {
            "id": "34857390002",
            "type": "WatchEvent",
            "actor": {"id": 67890, "login": "bob-real"},
            "repo": {"id": 9902, "name": "acme-org/secret-proj-b"},
            "org": None,
            "public": True,
            "created_at": "2024-01-15T12:05:10Z",
        },
    ]
    events_h2 = [
        {
            "id": "34857390003",
            "type": "IssuesEvent",
            "actor": {"id": 12345, "login": "alice-real"},
            "repo": {"id": 9901, "name": "acme-org/secret-proj-a"},
            "org": {"id": 777, "login": "acme-org"},
            "public": False,
            "created_at": "2024-01-15T13:00:05Z",
        },
    ]
    f1 = tmp_path / "h1.json.gz"
    f2 = tmp_path / "h2.json.gz"
    s1 = _write_gh_gz(f1, events_h1)
    s2 = _write_gh_gz(f2, events_h2)

    layout = PhysicalLayoutSpec("parquet", "2.6", "2.0", "zstd", 3, True, True, True)
    anon = AnonymizationSpec(
        method="gh_archive_pseudonymize_v1",
        salt="test-salt-v1",
        preserved_columns=("event_type", "public", "created_at"),
        pseudonymized_columns=(
            "id",
            "actor_id",
            "actor_login",
            "repo_id",
            "repo_name",
            "org_id",
            "org_login",
        ),
    )
    orig_ord = OrderingSpec(
        "source", (), "nulls_last", "source_file_index_asc,source_row_index_asc"
    )
    sort_ord = OrderingSpec(
        "sorted",
        (
            SortKeySpec("actor_id", "asc"),
            SortKeySpec("created_at", "asc"),
            SortKeySpec("id", "asc"),
        ),
        "nulls_last",
        "source_file_index_asc,source_row_index_asc",
    )
    sel = SelectionSpec("full", None, "all rows")

    out1 = tmp_path / "orig1.parquet"
    out2 = tmp_path / "orig2.parquet"
    out_sorted = tmp_path / "ordered.parquet"
    materialize_variant_with_duckdb(
        [(s1, f1), (s2, f2)], sel, orig_ord, layout, 16, out1, anonymization=anon
    )
    materialize_variant_with_duckdb(
        [(s1, f1), (s2, f2)], sel, orig_ord, layout, 16, out2, anonymization=anon
    )
    materialize_variant_with_duckdb(
        [(s1, f1), (s2, f2)], sel, sort_ord, layout, 16, out_sorted, anonymization=anon
    )

    # Bit-identical determinism across runs & identical multiset across variants.
    assert sha256_file(out1) == sha256_file(out2)
    assert compute_row_order_digest(out1) == compute_row_order_digest(out2)
    assert compute_row_multiset_digest(out1) == compute_row_multiset_digest(out_sorted)

    con = duckdb.connect()
    try:
        rows = con.sql(f"SELECT * FROM read_parquet('{out1}') ORDER BY id").fetchall()
    finally:
        con.close()

    assert len(rows) == 3
    # Surrogate event IDs are 1..3; real GitHub IDs and strings are absent.
    assert [r[0] for r in rows] == [1, 2, 3]
    # event_type, public, and real created_at preserved verbatim (no timestamp shift).
    assert [r[1] for r in rows] == ["PushEvent", "WatchEvent", "IssuesEvent"]
    assert [r[8] for r in rows] == [True, True, False]
    assert [str(r[9]) for r in rows] == [
        "2024-01-15 12:00:01",
        "2024-01-15 12:05:10",
        "2024-01-15 13:00:05",
    ]

    # Cross-file surrogate consistency for alice-real & acme-org/secret-proj-a.
    assert rows[0][2] == rows[2][2]  # actor_id
    assert rows[0][3] == rows[2][3]  # actor_login
    assert rows[0][4] == rows[2][4]  # repo_id
    assert rows[0][5] == rows[2][5]  # repo_name
    assert rows[0][6] == rows[2][6]  # org_id
    assert rows[0][7] == rows[2][7]  # org_login

    # Distinct actor/repo get distinct surrogates; owner prefix is shared for acme-org repos.
    assert rows[0][2] != rows[1][2]
    assert rows[0][4] != rows[1][4]
    assert rows[0][5].split("/")[0] == rows[1][5].split("/")[0]
    assert rows[0][5].split("/")[1] != rows[1][5].split("/")[1]

    # Exact NULL preservation for org_id / org_login.
    assert rows[1][6] is None and rows[1][7] is None
    assert rows[0][6] is not None and rows[0][7] is not None

    # Synthetic token format checks & zero real PII leaked.
    all_text = json.dumps(rows, default=str)
    for leaked in (
        "alice-real",
        "bob-real",
        "acme-org",
        "secret-proj",
        "34857390001",
        "12345",
        "67890",
        "9901",
        "should be stripped",
    ):
        assert leaked not in all_text
    for r in rows:
        assert re.match(r"^actor_[0-9a-f]{12}$", r[3])
        assert re.match(r"^owner_[0-9a-f]{12}/repo_[0-9a-f]{12}$", r[5])
        if r[7] is not None:
            assert re.match(r"^org_[0-9a-f]{12}$", r[7])
