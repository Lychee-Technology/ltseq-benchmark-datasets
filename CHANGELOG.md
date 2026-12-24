# Changelog

Snapshots are immutable once tagged. Older manifests under `manifests/snapshots/` are always preserved when new snapshots are added.

## v0.1.0 (Initial Snapshot)

- **Status**: Manifests and tooling delivered in PR #2; Git tag `v0.1.0` to be created on `main` after merge.
- **Catalog tooling**: `ltseq-benchmark-datasets` `0.1.0` (Python `3.13.18`, **DuckDB `2.0.1`** — sole runtime dependency).
- **Backend**: Pure **DuckDB `2.0.1`** parses, samples, sorts (with out-of-core disk spilling and optional `--mem-limit`), writes canonical **Parquet v2 + ZSTD (level 3)** outputs, and verifies physical order, schema, and canonical block-SHA-256 row digests (no `pyarrow` runtime dependency).
- **Supported source formats**: `parquet`, `gh_archive_ndjson_gz` (10-column metadata-only), `wikimedia_pageviews_gz` (5-column UTF-8).
- **Onboarded public datasets (all `public_real`, anonymous HTTPS, no NonCommercial restrictions)**:
  1. **`nyc_tlc_yellow_2023`** — NYC TLC Yellow Taxi Trip Records, Jan 2023 (`3,066,766` rows, `47.7 MB` Parquet)
     - Canonical manifest digest: `c70509e9136f3b5df58e8cec604aa9b6f73196b91d5ed532a537aa13c21abadf`
  2. **`gh_archive_2024_01`** — GH Archive public GitHub event stream, `2024-01-15 12:00–15:59 UTC` (`1,093,939` rows across 4 hourly `.json.gz` files, `527.8 MB` compressed, metadata-only)
     - Canonical manifest digest: `17dc6c1848fe4580bbfccfa9fdfbb9d28fc250ec9f497c5926452f5706d41ec7`
  3. **`wikimedia_pageviews_2024_01`** — Wikimedia Analytics hourly pageviews, `2024-01-15 12:00 UTC` (`7,753,171` rows, `65.7 MB` compressed, **CC0 1.0**)
     - Canonical manifest digest: `e1b0b2183aefe0b642d0231e2c5988d75b2852e28199d81fd2e6fc90415272c7`
- **Removed sources**: ClickBench `hits` removed due to `CC BY-NC-SA 4.0` (NonCommercial) conflict.
- **Survey added**: [docs/NYC_TLC_2020_2026_SURVEY.md](docs/NYC_TLC_2020_2026_SURVEY.md) covering all 327 NYC TLC files (`2020-01`..`2026-10`, 42.14 GB, 1.85B rows) and schema breaks.
- **Verification**:
  - Every dataset provides `small` (`100,000`-row `uniform_stride`, `row_group_size=16,384`) and `large` (`full`, `row_group_size=65,536`) profiles in both `original` and `ordered` variants.
  - Verified identical schema, `row_count`, and `row_multiset_digest` between `original` and `ordered` variants, physical sort order (`nulls_last`, intra-RG + cross-RG seams), offline replay, and structured failure handling.

### Post-merge Tagging & Metadata-Only GitHub Release

GitHub Releases in this repository are **metadata-only** — they attach **no** `.parquet`, `.gz`, or other dataset files. Release assets contain only `snapshot.json`, the individual dataset manifests, `release-metadata.json` (source URLs, tool versions, and expected Parquet `file_sha256` / canonical digests), and `SHA256SUMS.txt`.

After merging to `main`, create the independent snapshot tag and publish the metadata-only release:

```bash
git checkout main
git pull --ff-only
git tag -a v0.1.0 -m "Benchmark dataset catalog snapshot v0.1.0 (nyc_tlc_yellow_2023, gh_archive_2024_01, wikimedia_pageviews_2024_01)"
git push origin v0.1.0

# Export metadata-only assets outside the repo and publish the Release
uv run ltseq-datasets export-release-metadata --snapshot v0.1.0 --out /tmp/ltseq-datasets-v0.1.0-meta
gh release create v0.1.0 /tmp/ltseq-datasets-v0.1.0-meta/* \
  --title "v0.1.0 (metadata only)" \
  --notes "Metadata-only snapshot release containing source URLs, tool versions, and SHA-256 digests of canonical Parquet v2 + ZSTD outputs. No dataset files are attached."
```
