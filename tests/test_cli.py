"""CLI tests covering success paths and exit code 2 structured missing-data responses."""

from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path

from ltseq_datasets.cli import main


def test_cli_list_inspect_digest_check_catalog(synthetic_catalog, capsys) -> None:
    catalog_root, _, digest, _ = synthetic_catalog

    assert main(["list", "--catalog-root", str(catalog_root), "--json"]) == 0
    list_out = json.loads(capsys.readouterr().out)
    assert list_out["snapshots"][0]["snapshot_id"] == "v0.2.0"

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

    manifest_file = catalog_root / "manifests" / "snapshots" / "v0.2.0" / "fixture_events.json"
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

    # Online materialize (rebuild from local fixture source) -> exit 0, then verify -> exit 0
    rc_ok = main(
        [
            "materialize",
            "fixture_events",
            "--profile",
            "small",
            "--rebuild-from-source",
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
            "--mem-limit",
            "200MB",
            "--json",
        ]
    )
    assert rc_ver == 0
    ver_out = json.loads(capsys.readouterr().out)
    assert ver_out["status"] == "ok"


def test_cli_export_release_metadata_real_catalog(tmp_path: Path, capsys) -> None:
    from ltseq_datasets import find_catalog_root, sha256_file

    root = find_catalog_root()
    out_dir = tmp_path / "release_bundle"
    empty_cfg = tmp_path / "empty_config.json"
    empty_cfg.write_text("{}", encoding="utf-8")
    rc = main(
        [
            "export-release-metadata",
            "--snapshot",
            "v0.2.0",
            "--out",
            str(out_dir),
            "--config",
            str(empty_cfg),
            "--catalog-root",
            str(root),
            "--json",
        ]
    )
    assert rc == 0
    res = json.loads(capsys.readouterr().out)
    assert res["status"] == "ok"
    assert res["release_policy"] == "metadata_only"
    assert res["contains_data_files"] is False

    # Zero data files in metadata-only release bundle.
    exported = sorted(p.name for p in out_dir.iterdir())
    assert exported == [
        "SHA256SUMS.txt",
        "gh_archive_2024_01.json",
        "nyc_tlc_fhvhv_2025_h1.json",
        "nyc_tlc_yellow_2023.json",
        "nyc_tlc_yellow_2025.json",
        "release-metadata.json",
        "snapshot.json",
        "wikimedia_pageviews_2024_01.json",
        "wikimedia_pageviews_2024_01_6h.json",
    ]
    assert not any(name.endswith((".parquet", ".gz", ".csv")) for name in exported)

    meta = json.loads((out_dir / "release-metadata.json").read_text(encoding="utf-8"))
    assert meta["release_policy"] == "release_assets_and_metadata"
    ds_by_id = {d["dataset_id"]: d for d in meta["datasets"]}
    assert set(ds_by_id) == {
        "gh_archive_2024_01",
        "nyc_tlc_fhvhv_2025_h1",
        "nyc_tlc_yellow_2023",
        "nyc_tlc_yellow_2025",
        "wikimedia_pageviews_2024_01",
        "wikimedia_pageviews_2024_01_6h",
    }
    for ds in ds_by_id.values():
        assert ds["tool_versions"]["duckdb"]
        assert "pyarrow" not in ds["tool_versions"]
        assert ds["sources"] and all(
            s["url"].startswith("https://") and len(s["sha256"]) == 64 for s in ds["sources"]
        )
        for prof_info in ds["parquet_outputs"].values():
            assert prof_info["tier"] in ("A", "B", "C", "D")
            assert prof_info["distribution"] in ("release_asset", "rebuild_only")
            for variant_name in ("original", "ordered"):
                out_info = prof_info["variants"][variant_name]
                assert len(out_info["file_sha256"]) == 64
                assert len(out_info["row_order_digest"]) == 64
                assert len(out_info["row_multiset_digest"]) == 64
                if prof_info["distribution"] == "release_asset":
                    assert out_info["release_asset_url"].startswith("https://")
                    assert out_info["size_bytes"] < 2 * 1024 * 1024 * 1024
                else:
                    assert out_info["release_asset_url"] is None
    fhvhv_med = ds_by_id["nyc_tlc_fhvhv_2025_h1"]["parquet_outputs"]["medium"]
    assert fhvhv_med["tier"] == "B"
    assert fhvhv_med["distribution"] == "release_asset"
    assert fhvhv_med["variants"]["original"]["row_count"] == 35_000_000
    assert fhvhv_med["variants"]["ordered"]["row_count"] == 35_000_000

    # Every line in SHA256SUMS.txt matches disk bytes.
    sums_lines = (out_dir / "SHA256SUMS.txt").read_text(encoding="utf-8").strip().splitlines()
    assert len(sums_lines) == 8
    for line in sums_lines:
        expected_sha, filename = line.split("  ", 1)
        actual_sha, _ = sha256_file(out_dir / filename)
        assert actual_sha == expected_sha


def test_cli_rebuild_from_source_overrides_config_skip_and_rejects_cli_conflict(
    synthetic_catalog, tmp_path: Path, capsys
) -> None:
    catalog_root, _, digest, _ = synthetic_catalog
    cache_dir = tmp_path / "cli_cache"
    cfg_file = tmp_path / "skip.json"
    cfg_file.write_text(json.dumps({"skip_build_tiers": ["D"]}), encoding="utf-8")

    # Explicit --rebuild-from-source overrides JSON config skip setting.
    rc_ok = main(
        [
            "materialize",
            "fixture_events",
            "--profile",
            "small",
            "--config",
            str(cfg_file),
            "--rebuild-from-source",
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
    assert ok_out["materialization_mode"] == "rebuilt_from_source"
    assert ok_out["replayed_from_prepared_cache"] is False

    # Conflicting CLI flags are rejected loudly.
    rc_conflict = main(
        [
            "materialize",
            "fixture_events",
            "--profile",
            "small",
            "--skip-build",
            "--rebuild-from-source",
            "--cache-dir",
            str(cache_dir),
            "--catalog-root",
            str(catalog_root),
            "--json",
        ]
    )
    assert rc_conflict == 2
    conflict_out = json.loads(capsys.readouterr().out)
    assert conflict_out["reason_code"] == "INVALID_MANIFEST"
    assert conflict_out["suppress_comparison"] is True


def test_cli_non_utf8_config_and_digest_return_invalid_manifest(
    synthetic_catalog, tmp_path: Path, capsys
) -> None:
    catalog_root, _, _, _ = synthetic_catalog
    bad_file = tmp_path / "bad_utf8.json"
    bad_file.write_bytes(b"\xff\xfe\x00\x01")

    rc_mat = main(
        [
            "materialize",
            "fixture_events",
            "--profile",
            "small",
            "--config",
            str(bad_file),
            "--catalog-root",
            str(catalog_root),
            "--json",
        ]
    )
    assert rc_mat == 2
    mat_out = json.loads(capsys.readouterr().out)
    assert mat_out["reason_code"] == "INVALID_MANIFEST"
    assert mat_out["suppress_comparison"] is True

    rc_dig = main(["digest", str(bad_file)])
    assert rc_dig == 2
    assert "INVALID_MANIFEST" in capsys.readouterr().err


def test_cli_tests_ignore_isolated_home_config(synthetic_catalog, tmp_path: Path, capsys) -> None:
    catalog_root, _, digest, _ = synthetic_catalog
    home_cfg = Path.home() / ".config" / "ltseq-benchmark-datasets" / "config.json"
    home_cfg.parent.mkdir(parents=True, exist_ok=True)
    home_cfg.write_text(json.dumps({"offline": True}), encoding="utf-8")

    explicit_cfg = tmp_path / "online.json"
    explicit_cfg.write_text(json.dumps({"offline": False}), encoding="utf-8")
    rc = main(
        [
            "materialize",
            "fixture_events",
            "--profile",
            "small",
            "--config",
            str(explicit_cfg),
            "--rebuild-from-source",
            "--cache-dir",
            str(tmp_path / "cache"),
            "--catalog-root",
            str(catalog_root),
            "--expected-manifest-digest",
            digest,
            "--json",
        ]
    )
    assert rc == 0
    assert json.loads(capsys.readouterr().out)["status"] == "ok"


def test_cli_rejects_unknown_local_files_and_skip_build_datasets(
    synthetic_catalog, tmp_path: Path, capsys
) -> None:
    catalog_root, _, _, _ = synthetic_catalog
    bad_configs = [
        (
            "bad_skip_ds",
            {"skip_build_datasets": ["fixture_typo"]},
            "Unknown dataset",
        ),
        (
            "bad_local_ds",
            {"local_files": {"fixture_typo": {"small": {"original": "a.parquet"}}}},
            "Unknown dataset",
        ),
        (
            "bad_local_profile",
            {"local_files": {"fixture_events": {"meduim": {"original": "a.parquet"}}}},
            "Unknown profile",
        ),
        (
            "bad_local_variant",
            {"local_files": {"fixture_events": {"small": {"orginal": "a.parquet"}}}},
            "Unknown variant",
        ),
    ]
    for name, payload, expected_msg in bad_configs:
        cfg_file = tmp_path / f"{name}.json"
        cfg_file.write_text(json.dumps(payload), encoding="utf-8")
        for subcmd in ("materialize", "verify"):
            rc = main(
                [
                    subcmd,
                    "fixture_events",
                    "--profile",
                    "small",
                    "--config",
                    str(cfg_file),
                    "--catalog-root",
                    str(catalog_root),
                    "--json",
                ]
            )
            assert rc == 2, (name, subcmd)
            err = json.loads(capsys.readouterr().out)
            assert err["reason_code"] == "INVALID_MANIFEST", (name, subcmd, err)
            assert err["suppress_comparison"] is True
            assert expected_msg in err["message"], (name, subcmd, err)


def test_no_duckdb_progress_bar_under_python_m(tmp_path: Path) -> None:
    """DuckDB enables its stdout progress bar under ``python -m``, which would corrupt ``--json``.

    The bar only shows on slow queries, so check the setting on every connection the package opens.
    """
    probe = tmp_path / "probe"
    probe.mkdir()
    # Like ``ltseq_datasets``, the package imports duckdb before its ``-m`` module runs.
    (probe / "__init__.py").write_text("import ltseq_datasets\n", encoding="utf-8")
    (probe / "main.py").write_text(
        """
import json
from pathlib import Path

import duckdb
from ltseq_datasets import hashing, readers

QUERY = "SELECT current_setting('enable_progress_bar')"
path = Path(__file__).with_name("t.parquet")
default = duckdb.connect()
default.execute(f"COPY (SELECT 1 AS x) TO '{path}' (FORMAT parquet)")
seen = [hashing.open_duckdb_spill_con().execute(QUERY).fetchall()[0][0]]

def recording(*args, **kwargs):
    con = hashing.connect_duckdb(*args, **kwargs)
    seen.append(con.execute(QUERY).fetchall()[0][0])
    return con

readers.connect_duckdb = recording
readers.read_parquet_metadata(path)
print(json.dumps({"default": default.execute(QUERY).fetchall()[0][0], "package": seen}))
""",
        encoding="utf-8",
    )
    proc = subprocess.run(
        [sys.executable, "-m", "probe.main"],
        cwd=tmp_path,
        env={**os.environ, "PYTHONPATH": str(tmp_path)},
        check=True,
        capture_output=True,
        text=True,
    )
    assert json.loads(proc.stdout) == {"default": True, "package": [False, False]}


def test_json_report_is_valid_under_python_m(synthetic_catalog) -> None:
    catalog_root, _, _, _ = synthetic_catalog
    proc = subprocess.run(
        [
            sys.executable,
            "-m",
            "ltseq_datasets.cli",
            "list",
            "--catalog-root",
            str(catalog_root),
            "--json",
        ],
        check=True,
        capture_output=True,
        text=True,
    )
    assert json.loads(proc.stdout)["snapshots"][0]["snapshot_id"] == "v0.2.0"
