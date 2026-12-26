# Changelog

Snapshots are immutable once tagged. Older manifests under `manifests/snapshots/` are always preserved when new snapshots are added.

## v0.2.0

- **Snapshot digest**: `69df336d55592da6bebc1aa23cdbb94715243ebc450ae73f8bb5916c2ec3e49c`
- **Catalog tooling**: `ltseq-benchmark-datasets` `0.2.0` (Python `3.13.18`, **DuckDB `2.0.1`** — sole runtime dependency).
- **Fixed**: `--json` reports are valid JSON when the CLI is started with `python -m ltseq_datasets.cli`; DuckDB's progress bar no longer reaches stdout (#4).
- **Backend**: Pure **DuckDB `2.0.1`** parses, samples (zero-sort per-file `uniform_stride` fast path), sorts (with `MemAvailable`/cgroup-aware out-of-core disk spilling and optional `--mem-limit`), applies Option 1A GH Archive pseudonymization, writes canonical **Parquet v2 + ZSTD (level 3)** outputs, and verifies physical order, schema, and canonical block-SHA-256 row digests (no `pyarrow` runtime dependency).
- **Tiered distribution & local JSON config reuse**:
  - Tiers **D** and **B** (`release_asset`, 24 Parquet files totaling `4.16 GiB`, max single file `988.5 MiB` `< 2 GiB` GitHub Release hard limit) are exported as GitHub Release assets alongside pinned SHA-256 digests and manifests.
  - Tier **C** (`rebuild_only`) is not uploaded to GitHub Releases; configure `ltseq-datasets.config.json` (`skip_build_tiers: ["C"]`, `verify_mode: "sha256"`, optional `local_files`) to skip rebuilding and reuse verified local files. Environment variables are ignored.
- **Onboarded public datasets (all `public_real`, anonymous HTTPS, no NonCommercial restrictions)**:
  1. **`nyc_tlc_yellow_2023`** — Jan 2023 (`3,066,766` rows, Tier D `release_asset`)
     - Manifest digest: `6bf9ddecb8e78605654f4ea20a65027bb5c67e95a634e153f50913d876678a09`
  2. **`gh_archive_2024_01`** — `2024-01-15 12:00–15:59 UTC` (`1,093,939` rows, Tier D `release_asset`, **Option 1A pseudonymized**, real `created_at` preserved)
     - Manifest digest: `e645c7bf4fbd5c8778e734b6f84cf79ebad884da9e013a63a84eedddaf76256d`
  3. **`wikimedia_pageviews_2024_01`** — `2024-01-15 12:00 UTC` (`7,753,171` rows, Tier D `release_asset`, **CC0 1.0**)
     - Manifest digest: `35a790015757fcb1431921df1af5a4d8a56afe0ed86d775ab998c4c0d1c3c017`
  4. **`nyc_tlc_yellow_2025`** — Full year 2025 (`48,722,602` rows, uniform 20-col era #4, Tier B `large` `release_asset`: `794.4 MB` / `686.8 MB`)
     - Manifest digest: `232a0d3035dac88ff783ec3e428feced7d24c492be36218910b6f7af81eba9bc`
  5. **`wikimedia_pageviews_2024_01_6h`** — `2024-01-15 12:00–17:59 UTC` (`48,928,827` rows, **CC0 1.0**, Tier B `large` `release_asset`: `425.8 MB` / `352.3 MB`)
     - Manifest digest: `be1489b5766a249591bd736ca1b045e10aed4dee50161a285555a0902f7c294d`
  6. **`nyc_tlc_fhvhv_2025_h1`** — H1 2025 (`120,995,191` rows, uniform 25-col era #4, Tier D `small` `release_asset`, Tier B `medium` `35M`-row `release_asset`: `1,036.5 MB` / `872.5 MB`, Tier C `large` **`rebuild_only`**: `3.10 GB` / `2.91 GB`)
     - Manifest digest: `7f80078bb092bf5e06dc8018af9f465d6d7a936da415064810d71a784a3bd325`
- **Removed sources**: ClickBench `hits` removed due to `CC BY-NC-SA 4.0` (NonCommercial) conflict.
- **Survey added**: [docs/NYC_TLC_2020_2026_SURVEY.md](docs/NYC_TLC_2020_2026_SURVEY.md) covering all 327 NYC TLC files (`2020-01`..`2026-10`, 42.14 GB, 1.85B rows) and schema breaks.

### Post-merge Tagging & GitHub Release Publishing

Follow [docs/RELEASE_SOP.md](docs/RELEASE_SOP.md) for the full pre-tag dry-run, tagging, verification, and failure-recovery procedure.

After merging to `main`, run the pre-tag helper script (defaults to dry-run; pass `--execute` to create and push the tag):

```bash
git checkout main
git pull --ff-only
uv run python scripts/tag_release.py v0.2.0
uv run python scripts/tag_release.py v0.2.0 --execute
```

Pushing a semver tag (`v*.*.*`) triggers [`.github/workflows/release.yml`](.github/workflows/release.yml), which uses per-dataset matrix jobs + runner disk cleanup + `$RUNNER_TEMP` SSD cache + `--mem-limit 8GB` to deterministically build, SHA-256-verify, and upload all `release_asset` Parquet files (skipping Tier C `rebuild_only`), metadata JSONs, and a combined `SHA256SUMS.txt`. You can also dry-run it manually via `workflow_dispatch` with `dry_run=true` (the default).

Manual local export remains available as well:

```bash
uv run ltseq-datasets export-release-metadata \
  --snapshot v0.2.0 \
  --include-assets \
  --cache-dir ~/.cache/ltseq-benchmark-datasets \
  --out /tmp/ltseq-datasets-v0.2.0-release

gh release create v0.2.0 /tmp/ltseq-datasets-v0.2.0-release/* \
  --title "v0.2.0" \
  --notes "Pinned snapshot v0.2.0 with verified Tier D/B Parquet v2 + ZSTD release assets (< 2 GiB each, GH Archive Option 1A pseudonymized) and metadata/SHA256SUMS.txt. Tier C nyc_tlc_fhvhv_2025_h1/large is rebuild_only."
```
