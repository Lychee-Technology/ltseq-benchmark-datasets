# Changelog

Snapshots are immutable once tagged. Older manifests under `manifests/snapshots/` are always preserved when new snapshots are added.

## v0.1.0 (Initial Snapshot)

- **Status**: Manifests and tooling delivered in PR #2; Git tag `v0.1.0` to be created on `main` after merge.
- **Catalog tooling**: `ltseq-benchmark-datasets` `0.1.0` (Python `3.13.18`, PyArrow `27.0.0`).
- **Supported source formats**: `parquet`, `gh_archive_ndjson_gz` (10-column metadata-only), `wikimedia_pageviews_gz` (5-column UTF-8).
- **Onboarded public datasets (all `public_real`, anonymous HTTPS, no NonCommercial restrictions)**:
  1. **`nyc_tlc_yellow_2023`** — NYC TLC Yellow Taxi Trip Records, Jan 2023 (`3,066,766` rows, `47.7 MB` Parquet)
     - Canonical manifest digest: `abf03211273ba2f4442128bfe25683c275a222c96241bfe227af281a83bc900b`
  2. **`gh_archive_2024_01`** — GH Archive public GitHub event stream, `2024-01-15 12:00–15:59 UTC` (`1,093,939` rows across 4 hourly `.json.gz` files, `527.8 MB` compressed, metadata-only)
     - Canonical manifest digest: `f3be953acb8f35161a5c6c0331b2697e0dde09a119dff7ee855cb0a91b8c43f7`
  3. **`wikimedia_pageviews_2024_01`** — Wikimedia Analytics hourly pageviews, `2024-01-15 12:00 UTC` (`7,753,171` rows, `65.7 MB` compressed, **CC0 1.0**)
     - Canonical manifest digest: `2b47629e98a1adf3f3712f260c31b3707ccd8ff3dee96e5b61ce0002fb66b5ef`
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
