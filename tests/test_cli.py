"""CLI tests covering success paths and exit code 2 structured missing-data responses."""

from __future__ import annotations

import json
from pathlib import Path

from ltseq_datasets.cli import main


def test_cli_list_inspect_digest_check_catalog(synthetic_catalog, capsys) -> None:
    catalog_root, _, digest, _ = synthetic_catalog

    assert main(["list", "--catalog-root", str(catalog_root), "--json"]) == 0
    list_out = json.loads(capsys.readouterr().out)
    assert list_out["snapshots"][0]["snapshot_id"] == "v0.1.0"

    assert (
        main(
            [
                "inspect",
                "fixture_events",
                "--catalog-root",
                str(catalog_root),
                "--expected-manifest-digest",
                digest,
            ]
        )
        == 0
    )
    insp_out = json.loads(capsys.readouterr().out)
    assert insp_out["manifest_digest"] == digest

    manifest_file = catalog_root / "manifests" / "snapshots" / "v0.1.0" / "fixture_events.json"
    assert main(["digest", str(manifest_file)]) == 0
    assert capsys.readouterr().out.strip() == digest

    assert main(["check-catalog", "--catalog-root", str(catalog_root), "--json"]) == 0
    chk_out = json.loads(capsys.readouterr().out)
    assert chk_out["status"] == "ok"


def test_cli_materialize_verify_and_structured_errors(
    synthetic_catalog, tmp_path: Path, capsys
) -> None:
    catalog_root, _, digest, _ = synthetic_catalog
    cache_dir = tmp_path / "cli_cache"

    # Offline missing cache -> exit code 2 + suppress_comparison=True
    rc = main(
        [
            "materialize",
            "fixture_events",
            "--profile",
            "small",
            "--offline",
            "--cache-dir",
            str(cache_dir),
            "--catalog-root",
            str(catalog_root),
            "--json",
        ]
    )
    assert rc == 2
    err_out = json.loads(capsys.readouterr().out)
    assert err_out["status"] == "missing_data"
    assert err_out["suppress_comparison"] is True
    assert err_out["reason_code"] == "CACHE_MISSING_OFFLINE"

    # Manifest digest mismatch -> exit code 2
    rc_bad = main(
        [
            "materialize",
            "fixture_events",
            "--profile",
            "small",
            "--cache-dir",
            str(cache_dir),
            "--catalog-root",
            str(catalog_root),
            "--expected-manifest-digest",
            "f" * 64,
            "--json",
        ]
    )
    assert rc_bad == 2
    bad_out = json.loads(capsys.readouterr().out)
    assert bad_out["reason_code"] == "MANIFEST_DIGEST_MISMATCH"
    assert bad_out["suppress_comparison"] is True

    # Online materialize -> exit 0, then verify -> exit 0
    rc_ok = main(
        [
            "materialize",
            "fixture_events",
            "--profile",
            "small",
            "--cache-dir",
            str(cache_dir),
            "--catalog-root",
            str(catalog_root),
            "--expected-manifest-digest",
            digest,
            "--json",
        ]
    )
    assert rc_ok == 0
    ok_out = json.loads(capsys.readouterr().out)
    assert ok_out["status"] == "ok"

    rc_ver = main(
        [
            "verify",
            "fixture_events",
            "--profile",
            "small",
            "--cache-dir",
            str(cache_dir),
            "--catalog-root",
            str(catalog_root),
            "--expected-manifest-digest",
            digest,
            "--json",
        ]
    )
    assert rc_ver == 0
    ver_out = json.loads(capsys.readouterr().out)
    assert ver_out["status"] == "ok"
