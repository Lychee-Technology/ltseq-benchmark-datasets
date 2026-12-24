"""Tests for manifest loading, canonical digest pinning, invariants, and snapshot coexistence."""

from __future__ import annotations

import copy
import json
from pathlib import Path

import pytest

from ltseq_datasets import (
    DatasetManifest,
    ManifestDigestMismatchError,
    ManifestError,
    ReasonCode,
    canonical_manifest_digest,
    list_snapshots,
    load_manifest,
    resolve_manifest,
    validate_catalog,
)


def test_canonical_digest_ignores_key_order_and_whitespace(synthetic_catalog) -> None:
    _, manifest_dict, expected_digest, _ = synthetic_catalog
    reversed_dict = dict(reversed(list(manifest_dict.items())))
    assert canonical_manifest_digest(reversed_dict) == expected_digest

    compact = json.dumps(reversed_dict, separators=(",", ":"))
    pretty = json.dumps(manifest_dict, indent=4)
    assert canonical_manifest_digest(json.loads(compact)) == canonical_manifest_digest(
        json.loads(pretty)
    )


def test_resolve_manifest_pins_digest_and_rejects_mismatch(synthetic_catalog) -> None:
    catalog_root, _, digest, _ = synthetic_catalog
    manifest, actual_digest, _ = resolve_manifest(
        catalog_root, "v0.1.0", "fixture_events", expected_manifest_digest=digest
    )
    assert actual_digest == digest
    assert manifest.dataset_id == "fixture_events"

    with pytest.raises(ManifestDigestMismatchError) as exc_info:
        resolve_manifest(
            catalog_root, "v0.1.0", "fixture_events", expected_manifest_digest="0" * 64
        )
    assert exc_info.value.reason_code == ReasonCode.MANIFEST_DIGEST_MISMATCH
    assert exc_info.value.suppress_comparison is True


def test_manifest_rejects_invalid_invariants(synthetic_catalog, tmp_path: Path) -> None:
    _, base_manifest, _, _ = synthetic_catalog

    # Bad SHA-256
    bad_sha = copy.deepcopy(base_manifest)
    bad_sha["sources"][0]["sha256"] = "not-a-sha256"
    with pytest.raises(ManifestError):
        DatasetManifest.from_dict(bad_sha)

    # Disallowed synthetic category
    bad_cat = copy.deepcopy(base_manifest)
    bad_cat["category"] = "synthetic_generated"
    with pytest.raises(ManifestError):
        DatasetManifest.from_dict(bad_cat)

    # Mismatched original vs ordered row_count
    bad_rc = copy.deepcopy(base_manifest)
    bad_rc["profiles"]["small"]["variants"]["ordered"]["row_count"] += 1
    with pytest.raises(ManifestError) as exc_rc:
        DatasetManifest.from_dict(bad_rc)
    assert exc_rc.value.reason_code == ReasonCode.ROW_MEMBERSHIP_MISMATCH

    # Mismatched original vs ordered row_multiset_digest
    bad_ms = copy.deepcopy(base_manifest)
    bad_ms["profiles"]["small"]["variants"]["ordered"]["row_multiset_digest"] = "a" * 64
    with pytest.raises(ManifestError) as exc_ms:
        DatasetManifest.from_dict(bad_ms)
    assert exc_ms.value.reason_code == ReasonCode.ROW_MEMBERSHIP_MISMATCH

    # Missing sort key column in schema
    bad_key = copy.deepcopy(base_manifest)
    bad_key["profiles"]["small"]["variants"]["ordered"]["ordering"]["keys"][0]["column"] = (
        "nonexistent_col"
    )
    with pytest.raises(ManifestError):
        DatasetManifest.from_dict(bad_key)

    # Unsupported null_order
    bad_null = copy.deepcopy(base_manifest)
    bad_null["profiles"]["small"]["variants"]["ordered"]["ordering"]["null_order"] = "nulls_first"
    with pytest.raises(ManifestError):
        DatasetManifest.from_dict(bad_null)

    # Tampered file on disk caught by snapshot index digest mismatch
    manifest_file = tmp_path / "tampered.json"
    tampered = copy.deepcopy(base_manifest)
    tampered["title"] = "Tampered Title"
    manifest_file.write_text(json.dumps(tampered), encoding="utf-8")
    with pytest.raises(ManifestDigestMismatchError):
        load_manifest(
            manifest_file, expected_manifest_digest=canonical_manifest_digest(base_manifest)
        )


def test_old_snapshot_preserved_when_new_snapshot_added(synthetic_catalog) -> None:
    catalog_root, base_manifest, v1_digest, _ = synthetic_catalog
    v2_dir = catalog_root / "manifests" / "snapshots" / "v0.2.0"
    v2_dir.mkdir(parents=True)

    v2_manifest = copy.deepcopy(base_manifest)
    v2_manifest["snapshot_id"] = "v0.2.0"
    v2_manifest["title"] = "Fixture Events v2"
    v2_digest = canonical_manifest_digest(v2_manifest)

    (v2_dir / "fixture_events.json").write_text(json.dumps(v2_manifest, indent=2), encoding="utf-8")
    (v2_dir / "snapshot.json").write_text(
        json.dumps(
            {
                "manifest_version": 1,
                "snapshot_id": "v0.2.0",
                "created_at": "2026-12-25T00:00:00Z",
                "datasets": [
                    {
                        "dataset_id": "fixture_events",
                        "manifest_file": "fixture_events.json",
                        "manifest_digest": v2_digest,
                    }
                ],
            }
        ),
        encoding="utf-8",
    )

    assert list_snapshots(catalog_root) == ["v0.1.0", "v0.2.0"]
    assert v1_digest != v2_digest
    res = validate_catalog(catalog_root)
    assert res["snapshot_count"] == 2
