#!/usr/bin/env python3
"""Pre-tag validation and safe annotated-tag helper for immutable catalog snapshots.

Defaults to dry-run mode. Pass ``--execute`` only after reviewing the pre-flight
output and running the ``release.yml`` dry-run workflow on GitHub Actions.
"""

from __future__ import annotations

import argparse
import re
import shutil
import subprocess
import sys
import tomllib
from pathlib import Path
from typing import Any

import duckdb

from ltseq_datasets import (
    find_catalog_root,
    load_manifest,
    load_snapshot,
    validate_catalog,
)

_SEMVER_TAG_RE = re.compile(r"^v[0-9]+\.[0-9]+\.[0-9]+$")
_DUCKDB_PIN_RE = re.compile(r"^duckdb==([0-9]+\.[0-9]+\.[0-9]+)$")


class ReleaseCheckError(RuntimeError):
    """Raised when a pre-tag safety or integrity check fails."""


def _run(
    cmd: list[str],
    *,
    cwd: Path,
    check: bool = True,
) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        cmd,
        cwd=cwd,
        check=check,
        capture_output=True,
        text=True,
    )


def _extract_pyproject_duckdb_pin(repo_root: Path) -> str:
    pyproject_path = repo_root / "pyproject.toml"
    if not pyproject_path.is_file():
        raise ReleaseCheckError(f"pyproject.toml not found under {repo_root}")
    data = tomllib.loads(pyproject_path.read_text(encoding="utf-8"))
    deps = data.get("project", {}).get("dependencies", [])
    for dep in deps:
        if not isinstance(dep, str):
            continue
        match = _DUCKDB_PIN_RE.match(dep.strip())
        if match:
            return match.group(1)
    raise ReleaseCheckError(
        "pyproject.toml must pin an exact duckdb==X.Y.Z dependency for reproducible releases"
    )


def validate_snapshot_and_duckdb_pin(repo_root: Path, snapshot_id: str) -> dict[str, Any]:
    """Validate catalog manifests, snapshot existence, and exact DuckDB version pinning."""
    if not _SEMVER_TAG_RE.match(snapshot_id):
        raise ReleaseCheckError(
            f"Invalid snapshot tag {snapshot_id!r}; expected semver format like 'v0.2.0'"
        )

    snap_dir = repo_root / "manifests" / "snapshots" / snapshot_id
    if not (snap_dir / "snapshot.json").is_file():
        raise ReleaseCheckError(f"Snapshot index not found: {snap_dir / 'snapshot.json'}")

    validate_catalog(repo_root)
    index, snap_digest = load_snapshot(snap_dir)

    pinned_duckdb = _extract_pyproject_duckdb_pin(repo_root)
    installed_duckdb = duckdb.__version__
    if installed_duckdb != pinned_duckdb:
        raise ReleaseCheckError(
            f"Installed DuckDB {installed_duckdb!r} does not match pyproject.toml pin "
            f"{pinned_duckdb!r}"
        )

    release_asset_count = 0
    rebuild_only_count = 0
    for entry in index.datasets:
        manifest, _ = load_manifest(
            snap_dir / entry.manifest_file, expected_manifest_digest=entry.manifest_digest
        )
        manifest_duckdb = manifest.tool_versions.get("duckdb")
        if manifest_duckdb != pinned_duckdb:
            raise ReleaseCheckError(
                f"Manifest {manifest.dataset_id}@{snapshot_id} pins duckdb={manifest_duckdb!r}, "
                f"expected {pinned_duckdb!r} from pyproject.toml"
            )
        for profile in manifest.profiles.values():
            if profile.distribution == "release_asset":
                release_asset_count += len(profile.variants)
            else:
                rebuild_only_count += len(profile.variants)

    return {
        "snapshot_id": snapshot_id,
        "snapshot_digest": snap_digest,
        "dataset_count": len(index.datasets),
        "release_asset_count": release_asset_count,
        "rebuild_only_count": rebuild_only_count,
        "duckdb_version": pinned_duckdb,
    }


def _resolve_tool(name: str) -> str:
    sibling = Path(sys.executable).parent / name
    if sibling.is_file():
        return str(sibling)
    found = shutil.which(name)
    if found:
        return found
    raise ReleaseCheckError(f"Required tool {name!r} not found in venv or PATH")


def run_local_quality_checks(repo_root: Path) -> None:
    """Run ruff check, ruff format --check, and pytest against the repository."""
    ruff = _resolve_tool("ruff")
    pytest_bin = _resolve_tool("pytest")
    checks = [
        [ruff, "check", "."],
        [ruff, "format", "--check", "."],
        [pytest_bin, "-q"],
    ]
    for cmd in checks:
        proc = _run(cmd, cwd=repo_root, check=False)
        if proc.returncode != 0:
            output = (proc.stdout + "\n" + proc.stderr).strip()
            raise ReleaseCheckError(f"Check failed: {' '.join(cmd)}\n{output}")


def check_git_ready(
    repo_root: Path,
    snapshot_id: str,
    *,
    branch: str = "main",
    remote: str = "origin",
) -> str:
    """Verify clean working tree, synced target branch, and unused local/remote tag."""
    status = _run(["git", "status", "--porcelain"], cwd=repo_root)
    if status.stdout.strip():
        raise ReleaseCheckError(
            "Working tree is not clean; commit or stash all changes before tagging:\n"
            + status.stdout.strip()
        )

    current_branch = _run(
        ["git", "rev-parse", "--abbrev-ref", "HEAD"], cwd=repo_root
    ).stdout.strip()
    if current_branch != branch:
        raise ReleaseCheckError(
            f"Current branch is {current_branch!r}; switch to {branch!r} before tagging"
        )

    fetch = _run(["git", "fetch", "--tags", remote, branch], cwd=repo_root, check=False)
    if fetch.returncode != 0:
        raise ReleaseCheckError(
            f"Failed to fetch {remote}/{branch}: {(fetch.stderr or fetch.stdout).strip()}"
        )

    head_sha = _run(["git", "rev-parse", "HEAD"], cwd=repo_root).stdout.strip()
    remote_sha = _run(["git", "rev-parse", f"{remote}/{branch}"], cwd=repo_root).stdout.strip()
    if head_sha != remote_sha:
        raise ReleaseCheckError(
            f"HEAD ({head_sha[:12]}) does not match {remote}/{branch} ({remote_sha[:12]}); "
            "pull or push before tagging"
        )

    local_tag = _run(
        ["git", "show-ref", "--verify", "--quiet", f"refs/tags/{snapshot_id}"],
        cwd=repo_root,
        check=False,
    )
    if local_tag.returncode == 0:
        raise ReleaseCheckError(
            f"Local tag {snapshot_id!r} already exists; snapshots are immutable"
        )

    remote_tag = _run(
        ["git", "ls-remote", "--tags", remote, f"refs/tags/{snapshot_id}"],
        cwd=repo_root,
    )
    if remote_tag.stdout.strip():
        raise ReleaseCheckError(
            f"Remote tag {snapshot_id!r} already exists on {remote}; snapshots are immutable"
        )

    return head_sha


def check_release_state(
    repo_root: Path,
    snapshot_id: str,
    *,
    allow_existing_draft: bool = False,
) -> str:
    """Verify no immutable published GitHub Release already exists for ``snapshot_id``."""
    gh = shutil.which("gh")
    if not gh:
        return "skipped_no_gh"

    proc = _run(
        [gh, "release", "view", snapshot_id, "--json", "isDraft", "--jq", ".isDraft"],
        cwd=repo_root,
        check=False,
    )
    if proc.returncode == 0:
        is_draft = proc.stdout.strip().lower()
        if is_draft == "true":
            if allow_existing_draft:
                return "existing_draft"
            raise ReleaseCheckError(
                f"Draft GitHub Release {snapshot_id!r} already exists; "
                "inspect it or pass --allow-existing-draft to proceed"
            )
        raise ReleaseCheckError(
            f"GitHub Release {snapshot_id!r} is already published (isDraft={is_draft!r}) "
            "and immutable; cut a new snapshot version instead"
        )

    if "release not found" in proc.stderr.lower():
        return "not_found"

    raise ReleaseCheckError(
        f"Failed to inspect GitHub Release {snapshot_id!r}: {(proc.stderr or proc.stdout).strip()}"
    )


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Validate invariants and safely create/push an immutable snapshot tag.",
    )
    parser.add_argument("snapshot_id", help="Semver snapshot tag (e.g. v0.2.0)")
    parser.add_argument(
        "--execute",
        action="store_true",
        help="Actually create and push the annotated tag (default is dry-run)",
    )
    parser.add_argument("--branch", default="main", help="Required branch (default: main)")
    parser.add_argument("--remote", default="origin", help="Git remote (default: origin)")
    parser.add_argument(
        "--skip-tests",
        action="store_true",
        help="Skip local ruff check, ruff format --check, and pytest",
    )
    parser.add_argument(
        "--allow-existing-draft",
        action="store_true",
        help="Allow tagging when a draft GitHub Release already exists for this tag",
    )
    parser.add_argument(
        "--message",
        default=None,
        help="Optional annotated tag message",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        repo_root = find_catalog_root(Path(__file__).resolve().parent)
        summary = validate_snapshot_and_duckdb_pin(repo_root, args.snapshot_id)
        if not args.skip_tests:
            run_local_quality_checks(repo_root)
        head_sha = check_git_ready(
            repo_root,
            args.snapshot_id,
            branch=args.branch,
            remote=args.remote,
        )
        release_state = check_release_state(
            repo_root,
            args.snapshot_id,
            allow_existing_draft=args.allow_existing_draft,
        )
    except Exception as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1

    tag_message = (
        args.message
        or f"Benchmark dataset catalog snapshot {args.snapshot_id} "
        f"(snapshot_digest={summary['snapshot_digest'][:16]})"
    )

    print("=== Pre-tag Validation Summary ===")
    print(f"  snapshot_id:         {summary['snapshot_id']}")
    print(f"  snapshot_digest:     {summary['snapshot_digest']}")
    print(f"  datasets:            {summary['dataset_count']}")
    print(f"  release_asset vars:  {summary['release_asset_count']}")
    print(f"  rebuild_only vars:   {summary['rebuild_only_count']}")
    print(f"  duckdb pin:          {summary['duckdb_version']}")
    print(f"  target commit:       {head_sha} ({args.branch} == {args.remote}/{args.branch})")
    print(f"  github release:      {release_state}")
    if release_state == "skipped_no_gh":
        print("  WARNING: 'gh' CLI not found; GitHub Release state was not checked.")
    if args.skip_tests:
        print("  WARNING: local ruff/pytest checks were skipped (--skip-tests).")

    tag_cmd = ["git", "tag", "-a", args.snapshot_id, "-m", tag_message]
    push_cmd = ["git", "push", args.remote, f"refs/tags/{args.snapshot_id}"]

    if not args.execute:
        print("\n[DRY RUN] No tag was created or pushed.")
        print("Recommended pre-flight workflow dry-run:")
        print(
            f"  gh workflow run release.yml --ref {args.branch} "
            f"-f snapshot_id={args.snapshot_id} -f dry_run=true"
        )
        print("Commands that --execute will run:")
        print(f"  {' '.join(tag_cmd)}")
        print(f"  {' '.join(push_cmd)}")
        return 0

    try:
        _run(tag_cmd, cwd=repo_root)
    except subprocess.CalledProcessError as exc:
        print(
            f"ERROR: command failed ({' '.join(exc.cmd)}):\n{(exc.stderr or exc.stdout).strip()}",
            file=sys.stderr,
        )
        return 1

    try:
        _run(push_cmd, cwd=repo_root)
    except subprocess.CalledProcessError as exc:
        print(
            f"ERROR: command failed ({' '.join(exc.cmd)}):\n{(exc.stderr or exc.stdout).strip()}",
            file=sys.stderr,
        )
        remote_check = _run(
            ["git", "ls-remote", "--tags", args.remote, f"refs/tags/{args.snapshot_id}"],
            cwd=repo_root,
            check=False,
        )
        if remote_check.returncode == 0 and remote_check.stdout.strip():
            print(
                f"NOTE: Tag {args.snapshot_id!r} appears to already exist on {args.remote}; "
                "leaving the local tag in place. Inspect the remote tag and release workflow.",
                file=sys.stderr,
            )
            return 1

        rollback = _run(["git", "tag", "-d", args.snapshot_id], cwd=repo_root, check=False)
        if rollback.returncode == 0:
            print(
                f"Rolled back unpushed local tag {args.snapshot_id!r} so you can retry cleanly.",
                file=sys.stderr,
            )
        else:
            print(
                f"WARNING: Failed to remove unpushed local tag {args.snapshot_id!r}: "
                f"{(rollback.stderr or rollback.stdout).strip()}\n"
                f"After confirming it is absent on {args.remote}, delete it manually with:\n"
                f"  git tag -d {args.snapshot_id}",
                file=sys.stderr,
            )
        return 1

    print(f"\nCreated and pushed annotated tag {args.snapshot_id} at {head_sha}.")
    print("Next steps:")
    print("  gh run list --workflow release.yml --limit 3")
    print(f"  gh release view {args.snapshot_id}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
