# Manifests

This directory stores immutable, versioned dataset manifests and their JSON Schema.

## Immutability Policy

- Once a snapshot under `manifests/snapshots/<snapshot_id>/` is tagged and released, its JSON files **must not be modified**.
- When an upstream source changes, a new source is added, or selection/ordering/layout parameters change, create a **new** snapshot directory (e.g., `v0.2.0`) and leave older snapshot directories intact.
- Each snapshot directory contains a `snapshot.json` index pinning the canonical SHA-256 `manifest_digest` of every dataset manifest in that snapshot.
- Consumers (such as `Lychee-Technology/ltseq#599`) should pin both the repository commit SHA and the canonical `manifest_digest` so drift is rejected immediately.

## Metadata-Only GitHub Releases

GitHub Releases attach **metadata only** (no `.parquet` or raw data files): `snapshot.json`, dataset manifests, `release-metadata.json` (source URLs, tool versions, and expected Parquet `file_sha256` / canonical digests), and `SHA256SUMS.txt`. Generate the bundle with:

```bash
uv run ltseq-datasets export-release-metadata --snapshot v0.1.0 --out /tmp/ltseq-datasets-v0.1.0-meta
```
