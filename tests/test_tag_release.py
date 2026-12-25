"""Unit tests for scripts/tag_release.py pre-tag validation and guards."""

from __future__ import annotations

import importlib.util
import json
import subprocess
from pathlib import Path
from types import ModuleType

import pytest

from ltseq_datasets import canonical_manifest_digest, find_catalog_root


def _load_tag_release_module() -> ModuleType:
    script_path = find_catalog_root() / "scripts" / "tag_release.py"
    spec = importlib.util.spec_from_file_location("tag_release", script_path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def _proc(args: list[str], returncode: int = 0, stdout: str = "", stderr: str = ""):
    return subprocess.CompletedProcess(args, returncode, stdout, stderr)


def test_validate_snapshot_and_duckdb_pin_real_catalog() -> None:
    mod = _load_tag_release_module()
    root = find_catalog_root()
    summary = mod.validate_snapshot_and_duckdb_pin(root, "v0.1.0")
    assert summary["snapshot_id"] == "v0.1.0"
    assert summary["dataset_count"] == 6
    assert summary["release_asset_count"] == 24
    assert summary["rebuild_only_count"] == 2
    assert summary["duckdb_version"] == "2.0.1"

    with pytest.raises(mod.ReleaseCheckError, match="Invalid snapshot tag"):
        mod.validate_snapshot_and_duckdb_pin(root, "0.1.0")

    with pytest.raises(mod.ReleaseCheckError, match="Snapshot index not found"):
        mod.validate_snapshot_and_duckdb_pin(root, "v9.9.9")


def test_validate_snapshot_rejects_duckdb_pin_mismatch(synthetic_catalog) -> None:
    mod = _load_tag_release_module()
    catalog_root, manifest_dict, _, _ = synthetic_catalog
    (catalog_root / "pyproject.toml").write_text(
        '[project]\nname = "x"\nversion = "0.1.0"\ndependencies = ["duckdb==2.0.1"]\n',
        encoding="utf-8",
    )

    bad = json.loads(json.dumps(manifest_dict))
    bad["tool_versions"]["duckdb"] = "1.5.5"
    bad_digest = canonical_manifest_digest(bad)
    snap_dir = catalog_root / "manifests" / "snapshots" / "v0.1.0"
    (snap_dir / "fixture_events.json").write_text(json.dumps(bad), encoding="utf-8")
    snap = json.loads((snap_dir / "snapshot.json").read_text(encoding="utf-8"))
    snap["datasets"][0]["manifest_digest"] = bad_digest
    (snap_dir / "snapshot.json").write_text(json.dumps(snap), encoding="utf-8")

    with pytest.raises(mod.ReleaseCheckError, match="pins duckdb="):
        mod.validate_snapshot_and_duckdb_pin(catalog_root, "v0.1.0")


def test_check_git_ready_guards(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    mod = _load_tag_release_module()

    def _mock_seq(overrides: dict[tuple[str, ...], subprocess.CompletedProcess[str]]):
        def _fake(cmd: list[str], *, cwd: Path, check: bool = True):
            key = tuple(cmd)
            if key in overrides:
                return overrides[key]
            defaults = {
                ("git", "status", "--porcelain"): _proc(cmd, 0, ""),
                ("git", "rev-parse", "--abbrev-ref", "HEAD"): _proc(cmd, 0, "main\n"),
                ("git", "fetch", "--tags", "origin", "main"): _proc(cmd, 0, ""),
                ("git", "rev-parse", "HEAD"): _proc(cmd, 0, "abc123\n"),
                ("git", "rev-parse", "origin/main"): _proc(cmd, 0, "abc123\n"),
                ("git", "show-ref", "--verify", "--quiet", "refs/tags/v0.1.0"): _proc(cmd, 1, ""),
                ("git", "ls-remote", "--tags", "origin", "refs/tags/v0.1.0"): _proc(cmd, 0, ""),
            }
            return defaults[key]

        monkeypatch.setattr(mod, "_run", _fake)

    _mock_seq({})
    assert mod.check_git_ready(tmp_path, "v0.1.0") == "abc123"

    _mock_seq({("git", "status", "--porcelain"): _proc([], 0, " M README.md\n")})
    with pytest.raises(mod.ReleaseCheckError, match="not clean"):
        mod.check_git_ready(tmp_path, "v0.1.0")

    _mock_seq({("git", "rev-parse", "--abbrev-ref", "HEAD"): _proc([], 0, "feat\n")})
    with pytest.raises(mod.ReleaseCheckError, match="switch to 'main'"):
        mod.check_git_ready(tmp_path, "v0.1.0")

    _mock_seq({("git", "rev-parse", "origin/main"): _proc([], 0, "def456\n")})
    with pytest.raises(mod.ReleaseCheckError, match="does not match origin/main"):
        mod.check_git_ready(tmp_path, "v0.1.0")

    _mock_seq({("git", "show-ref", "--verify", "--quiet", "refs/tags/v0.1.0"): _proc([], 0, "")})
    with pytest.raises(mod.ReleaseCheckError, match="Local tag 'v0.1.0' already exists"):
        mod.check_git_ready(tmp_path, "v0.1.0")

    _mock_seq(
        {
            ("git", "ls-remote", "--tags", "origin", "refs/tags/v0.1.0"): _proc(
                [], 0, "abc123\trefs/tags/v0.1.0\n"
            )
        }
    )
    with pytest.raises(mod.ReleaseCheckError, match="Remote tag 'v0.1.0' already exists"):
        mod.check_git_ready(tmp_path, "v0.1.0")


def test_check_release_state_guards(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    mod = _load_tag_release_module()

    monkeypatch.setattr(mod.shutil, "which", lambda _: None)
    assert mod.check_release_state(tmp_path, "v0.1.0") == "skipped_no_gh"

    monkeypatch.setattr(mod.shutil, "which", lambda _: "/usr/bin/gh")

    monkeypatch.setattr(
        mod,
        "_run",
        lambda cmd, *, cwd, check=True: _proc(cmd, 1, "", "release not found\n"),
    )
    assert mod.check_release_state(tmp_path, "v0.1.0") == "not_found"

    monkeypatch.setattr(
        mod,
        "_run",
        lambda cmd, *, cwd, check=True: _proc(cmd, 0, "false\n", ""),
    )
    with pytest.raises(mod.ReleaseCheckError, match="already published"):
        mod.check_release_state(tmp_path, "v0.1.0")

    monkeypatch.setattr(
        mod,
        "_run",
        lambda cmd, *, cwd, check=True: _proc(cmd, 0, "true\n", ""),
    )
    with pytest.raises(mod.ReleaseCheckError, match="Draft GitHub Release"):
        mod.check_release_state(tmp_path, "v0.1.0", allow_existing_draft=False)
    assert mod.check_release_state(tmp_path, "v0.1.0", allow_existing_draft=True) == (
        "existing_draft"
    )


def test_main_execute_rolls_back_local_tag_only_when_not_on_remote(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys
) -> None:
    mod = _load_tag_release_module()

    def _run_case(*, present_on_remote: bool) -> list[list[str]]:
        calls: list[list[str]] = []
        monkeypatch.setattr(mod, "find_catalog_root", lambda _p: tmp_path)
        monkeypatch.setattr(
            mod,
            "validate_snapshot_and_duckdb_pin",
            lambda _r, _s: {
                "snapshot_id": "v0.1.0",
                "snapshot_digest": "a" * 64,
                "dataset_count": 1,
                "release_asset_count": 2,
                "rebuild_only_count": 0,
                "duckdb_version": "2.0.1",
            },
        )
        monkeypatch.setattr(mod, "check_git_ready", lambda _r, _s, *, branch, remote: "abc123")
        monkeypatch.setattr(
            mod, "check_release_state", lambda _r, _s, *, allow_existing_draft: "not_found"
        )

        def _fake_run(cmd: list[str], *, cwd: Path, check: bool = True):
            calls.append(list(cmd))
            if cmd[:2] == ["git", "push"]:
                raise subprocess.CalledProcessError(1, cmd, stderr="network down\n")
            if cmd[:3] == ["git", "ls-remote", "--tags"]:
                out = "abc123\trefs/tags/v0.1.0\n" if present_on_remote else ""
                return _proc(cmd, 0, out, "")
            return _proc(cmd, 0, "", "")

        monkeypatch.setattr(mod, "_run", _fake_run)
        rc = mod.main(["v0.1.0", "--execute", "--skip-tests"])
        assert rc == 1
        return calls

    # Tag did not land on remote -> local tag must be rolled back.
    calls_missing = _run_case(present_on_remote=False)
    err_missing = capsys.readouterr().err
    assert ["git", "tag", "-d", "v0.1.0"] in calls_missing
    assert "Rolled back unpushed local tag" in err_missing

    # Tag already landed on remote -> local tag must NOT be deleted.
    calls_present = _run_case(present_on_remote=True)
    err_present = capsys.readouterr().err
    assert ["git", "tag", "-d", "v0.1.0"] not in calls_present
    assert "leaving the local tag in place" in err_present
