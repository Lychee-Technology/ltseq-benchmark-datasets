# Manifests

This directory stores immutable, versioned dataset manifests and their JSON Schema.

## Immutability Policy

- Once a snapshot under `manifests/snapshots/<snapshot_id>/` is tagged and released, its JSON files **must not be modified**.
- When an upstream source changes, a new source is added, or selection/ordering/layout parameters change, create a **new** snapshot directory (e.g., `v0.2.0`) and leave older snapshot directories intact.
- Each snapshot directory contains a `snapshot.json` index pinning the canonical SHA-256 `manifest_digest` of every dataset manifest in that snapshot.
- Consumers (such as `Lychee-Technology/ltseq#599`) should pin both the repository commit SHA and the canonical `manifest_digest` so drift is rejected immediately.

## Tiered GitHub Releases

GitHub Releases attach metadata (`snapshot.json`, dataset manifests, `release-metadata.json`, and combined `SHA256SUMS.txt`) alongside verified **Tier D and Tier B** (`distribution: "release_asset"`) Parquet v2 + ZSTD assets (each strictly `< 2 GiB`). **Tier C** (`distribution: "rebuild_only"`) profiles are excluded from GitHub Releases and rebuilt locally or reused via `ltseq-datasets.config.json`.

Automated publishing runs via [`.github/workflows/release.yml`](../.github/workflows/release.yml) on semver tag pushes (`v*.*.*`) or guarded `workflow_dispatch` runs (defaulting to `dry_run: true`). See [docs/RELEASE_SOP.md](../docs/RELEASE_SOP.md) and [`scripts/tag_release.py`](../scripts/tag_release.py) for the tagging SOP and pre-tag checks. To export a bundle locally:

```bash
# Metadata only
uv run ltseq-datasets export-release-metadata --snapshot v0.1.0 --out /tmp/ltseq-datasets-v0.1.0-meta

# Metadata + verified release_asset Parquet files (excludes rebuild_only profiles)
uv run ltseq-datasets export-release-metadata \
  --snapshot v0.1.0 \
  --include-assets \
  --cache-dir ~/.cache/ltseq-benchmark-datasets \
  --out /tmp/ltseq-datasets-v0.1.0-release
```
