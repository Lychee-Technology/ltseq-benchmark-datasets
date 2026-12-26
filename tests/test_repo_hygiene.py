"""Repository hygiene checks: catalog manifests valid and no data/secrets tracked in Git."""

from __future__ import annotations

import subprocess
from pathlib import Path

from ltseq_datasets import (
    DEFAULT_CONFIG_FILENAME,
    find_catalog_root,
    parse_config_file,
    validate_catalog,
)

_FORBIDDEN_SUFFIXES = (
    ".parquet",
    ".csv",
    ".tsv",
    ".arrow",
    ".ipc",
    ".feather",
    ".duckdb",
    ".pem",
    ".key",
    ".secret",
)


def test_real_catalog_manifests_validate() -> None:
    root = find_catalog_root()
    result = validate_catalog(root)
    assert result["status"] == "ok"
    assert result["snapshot_count"] >= 1
    current = next(s for s in result["snapshots"] if s["snapshot_id"] == "v0.2.0")
    dataset_ids = {d["dataset_id"] for d in current["datasets"]}
    assert dataset_ids == {
        "gh_archive_2024_01",
        "nyc_tlc_fhvhv_2025_h1",
        "nyc_tlc_yellow_2023",
        "nyc_tlc_yellow_2025",
        "wikimedia_pageviews_2024_01",
        "wikimedia_pageviews_2024_01_6h",
    }


def test_no_data_caches_or_credentials_tracked_in_git() -> None:
    root = find_catalog_root()
    proc = subprocess.run(
        ["git", "ls-files"],
        cwd=root,
        check=True,
        capture_output=True,
        text=True,
    )
    tracked = [line.strip() for line in proc.stdout.splitlines() if line.strip()]
    for rel in tracked:
        p = Path(rel)
        lower = rel.lower()
        assert not lower.endswith(_FORBIDDEN_SUFFIXES), f"Forbidden file tracked: {rel}"
        assert "credentials" not in lower, f"Potential credential file tracked: {rel}"
        assert p.name != ".env" and not p.name.startswith(".env."), f"Env file tracked: {rel}"
        assert p.name != DEFAULT_CONFIG_FILENAME, f"Local config file tracked: {rel}"

    example_cfg = root / "ltseq-datasets.config.example.json"
    assert example_cfg.is_file(), "Missing ltseq-datasets.config.example.json"
    parse_config_file(example_cfg)
