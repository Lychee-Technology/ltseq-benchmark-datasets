# Release & Tagging SOP

Every tagged snapshot under `manifests/snapshots/<snapshot_id>/` is **immutable**. Binary Parquet assets published to GitHub Releases must match the static `file_sha256` and `size_bytes` already pinned in Git; CI never generates or rewrites checksums dynamically.

## Overview

1. Merge the prepared snapshot manifests into `main`.
2. Run a `release.yml` **dry-run** on GitHub Actions to verify full runner builds and SHA-256 reproduction.
3. Run [`scripts/tag_release.py`](../scripts/tag_release.py) in dry-run mode, then with `--execute` to create and push the annotated tag.
4. Monitor the triggered release workflow and verify the published GitHub Release assets.
5. If anything fails after publication, **never overwrite the release or force-move the tag** — cut a new snapshot version.

---

## Phase 1: Pre-merge Snapshot Readiness

Before merging a snapshot PR (e.g. `v0.1.0`):

- Every variant in `manifests/snapshots/<snapshot_id>/` has been rebuilt from pinned upstream sources using the exact locked DuckDB version (`duckdb==2.0.1` in `pyproject.toml` and `uv.lock`).
- Every `release_asset` variant is strictly `< 2 GiB`, has a unique filename within the snapshot, and declares `release_asset_url` as `https://github.com/seqframe/benchmark-datasets/releases/download/<snapshot_id>/<filename>`. Only `v0.1.0` keeps its [pre-transfer URLs](MANIFEST_CONTRACT.md#repository-location--release_asset_url).
- All `rebuild_only` variants set `release_asset_url: null`.
- `snapshot.json` pins the canonical `manifest_digest` of every dataset manifest in the snapshot.
- `CI/check` passes on the PR head commit.

## Phase 2: Pre-tag GitHub Actions Dry-Run

After merging to `main`, run the release matrix workflow in `dry_run` mode on real GitHub-hosted runners (validates disk cleanup, memory limits, upstream availability, and exact byte reproduction without touching GitHub Releases):

```bash
git checkout main
git pull --ff-only

gh workflow run release.yml --ref main -f snapshot_id=v0.1.0 -f dry_run=true
gh run list --workflow release.yml --limit 3
gh run watch <run-id>
```

Do **not** tag until all matrix jobs in the dry-run succeed.

## Phase 3: Safe Pre-tag Check & Tagging (`scripts/tag_release.py`)

Run the helper script in **dry-run mode** first (default):

```bash
uv run python scripts/tag_release.py v0.1.0
```

It verifies:
- `snapshot_id` matches `vX.Y.Z` and `manifests/snapshots/<snapshot_id>/snapshot.json` exists;
- `validate_catalog()` succeeds with zero errors;
- `pyproject.toml` pins an exact `duckdb==X.Y.Z` matching both the installed DuckDB and every manifest's `tool_versions.duckdb`;
- `ruff check .`, `ruff format --check .`, and `pytest -q` pass;
- Git working tree is clean, current branch is `main`, `HEAD == origin/main`, and neither local nor remote tag `<snapshot_id>` exists;
- no published GitHub Release already exists for `<snapshot_id>` (and no draft release unless `--allow-existing-draft` is passed).

Once the dry-run summary looks right, create and push the annotated tag:

```bash
uv run python scripts/tag_release.py v0.1.0 --execute
```

## Phase 4: Monitor Release Workflow & Post-release Verification

Pushing the tag triggers [`.github/workflows/release.yml`](../.github/workflows/release.yml), which:
1. Validates the catalog and creates a **draft** release (verifying the remote tag matches `HEAD`).
2. Uploads metadata JSON files (`snapshot.json`, dataset manifests, `release-metadata.json`).
3. Builds and verifies every `release_asset` profile from upstream source against the pinned `file_sha256` and `size_bytes`, then uploads the Parquet files.
4. Merges metadata checksums and pinned `release_asset` SHA-256 values into `SHA256SUMS.txt`, uploads it, and publishes the release (`--draft=false`).

Monitor and verify:

```bash
gh run list --workflow release.yml --limit 3
gh run watch <run-id>
gh release view v0.1.0
```

Confirm:
- `isDraft` is `false`.
- All expected assets are attached (for `v0.1.0`: `snapshot.json`, 6 dataset manifests, `release-metadata.json`, `SHA256SUMS.txt`, and 24 `release_asset` Parquet files — zero Tier C `rebuild_only` files).
- Anonymous download smoke check succeeds in a clean cache directory:

```bash
uv run ltseq-datasets materialize nyc_tlc_yellow_2023 \
  --snapshot v0.1.0 \
  --profile small \
  --cache-dir /tmp/ltseq-release-smoke \
  --json
```

Confirm `materialization_mode` is `"release_asset"` and `status` is `"ok"`.

## Phase 5: Failure Recovery

- **Push failure during tagging** (e.g., network error or rejected push):
  - `scripts/tag_release.py --execute` checks `git ls-remote --tags origin refs/tags/<tag>` after a failed push. If the tag did not reach the remote, it automatically deletes the unpushed local tag (`git tag -d <tag>`) so you can retry cleanly.
  - If the script is interrupted before rolling back and a local tag remains, verify it is absent remotely (`git ls-remote --tags origin refs/tags/<tag>` produces no output), remove it with `git tag -d <tag>`, and re-run `scripts/tag_release.py`.
- **Failure while the release is still a draft** (e.g., transient upstream HTTP 503 or runner timeout):
  - Re-run the failed job in GitHub Actions once the transient issue clears. Because the release is still a draft and `release.yml` checks `isDraft == true`, the retry safely finishes uploading and publishes when all matrix jobs pass.
- **Failure caused by a manifest/tooling bug discovered before publication:**
  - Fix the issue on `main`, delete the unpublished draft release and unused tag only if nothing was ever published, and re-run Phases 2–4. A repository ruleset blocks updating or deleting `v*` tags, so an admin must disable it for the deletion and re-enable it right after.
- **Issue discovered after the release is published:**
  - **Do not** overwrite assets, re-upload with `--clobber`, or delete/re-push the tag. Create a new snapshot version (e.g., `v0.1.1` or `v0.2.0`), preserve the old snapshot directory intact, and repeat Phases 1–4.

## Manual Local Export Fallback

If GitHub Actions cannot run, export and verify locally from a warm cache:

```bash
uv run ltseq-datasets export-release-metadata \
  --snapshot v0.1.0 \
  --include-assets \
  --cache-dir ~/.cache/ltseq-benchmark-datasets \
  --out /tmp/ltseq-datasets-v0.1.0-release

gh release create v0.1.0 /tmp/ltseq-datasets-v0.1.0-release/* \
  --verify-tag \
  --title "v0.1.0" \
  --notes "Pinned snapshot v0.1.0 with verified Tier D/B Parquet v2 + ZSTD release assets (< 2 GiB each) and metadata/SHA256SUMS.txt. Tier C rebuild_only profiles are excluded."
```
