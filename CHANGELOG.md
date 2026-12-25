# Changelog

Snapshots are immutable once tagged. Older manifests under `manifests/snapshots/` are always preserved when new snapshots are added.

## v0.1.0 (Initial Tiered Snapshot)

- **Status**: Manifests and tooling delivered in PR #2; Git tag `v0.1.0` to be created on `main` after merge.
- **Snapshot digest**: `a872c420bc5110241cda8488379ca35a42ba76a5047f3cc91d063c1edf4f2d63`
- **Catalog tooling**: `ltseq-benchmark-datasets` `0.1.0` (Python `3.13.18`, **DuckDB `2.0.1`** — sole runtime dependency).
- **Backend**: Pure **DuckDB `2.0.1`** parses, samples (zero-sort per-file `uniform_stride` fast path), sorts (with `MemAvailable`/cgroup-aware out-of-core disk spilling and optional `--mem-limit`), applies Option 1A GH Archive pseudonymization, writes canonical **Parquet v2 + ZSTD (level 3)** outputs, and verifies physical order, schema, and canonical block-SHA-256 row digests (no `pyarrow` runtime dependency).
- **Tiered distribution & local JSON config reuse**:
  - Tiers **D** and **B** (`release_asset`, 24 Parquet files totaling `4.16 GiB`, max single file `988.5 MiB` `< 2 GiB` GitHub Release hard limit) are exported as GitHub Release assets alongside pinned SHA-256 digests and manifests.
  - Tier **C** (`rebuild_only`) is not uploaded to GitHub Releases; configure `ltseq-datasets.config.json` (`skip_build_tiers: ["C"]`, `verify_mode: "sha256"`, optional `local_files`) to skip rebuilding and reuse verified local files. Environment variables are ignored.
- **Onboarded public datasets (all `public_real`, anonymous HTTPS, no NonCommercial restrictions)**:
  1. **`nyc_tlc_yellow_2023`** — Jan 2023 (`3,066,766` rows, Tier D `release_asset`)
     - Manifest digest: `b94e09c8dc2f6593a427ab02d783fc472a6b6c173fa3f93182123f8e96913786`
  2. **`gh_archive_2024_01`** — `2024-01-15 12:00–15:59 UTC` (`1,093,939` rows, Tier D `release_asset`, **Option 1A pseudonymized**, real `created_at` preserved)
     - Manifest digest: `584c8f3c2163b6cfd5e200bd6d3d37e7dcadcaf37295cc7ed7d3a7f13548c385`
  3. **`wikimedia_pageviews_2024_01`** — `2024-01-15 12:00 UTC` (`7,753,171` rows, Tier D `release_asset`, **CC0 1.0**)
     - Manifest digest: `58be4f8ccfe6d28cbaea12a7c8b4b356b804a0c93325fe58cb5166e73b9b49f0`
  4. **`nyc_tlc_yellow_2025`** — Full year 2025 (`48,722,602` rows, uniform 20-col era #4, Tier B `large` `release_asset`: `794.4 MB` / `686.8 MB`)
     - Manifest digest: `3fd69f6c4927cc758e8b71f0320b137e0bcea6df708a150ef8f16c611fcc7ade`
  5. **`wikimedia_pageviews_2024_01_6h`** — `2024-01-15 12:00–17:59 UTC` (`48,928,827` rows, **CC0 1.0**, Tier B `large` `release_asset`: `425.8 MB` / `352.3 MB`)
     - Manifest digest: `85ae5bac803b7e9d88bef7a59b8d52ac89f7cbac18d4c36d3b5e01f46eddcfc5`
  6. **`nyc_tlc_fhvhv_2025_h1`** — H1 2025 (`120,995,191` rows, uniform 25-col era #4, Tier D `small` `release_asset`, Tier B `medium` `35M`-row `release_asset`: `1,036.5 MB` / `872.5 MB`, Tier C `large` **`rebuild_only`**: `3.10 GB` / `2.91 GB`)
     - Manifest digest: `96609bb8d859f65e467918b8e19c8ad915d8194491d06222d32de64833bfc2f0`
- **Removed sources**: ClickBench `hits` removed due to `CC BY-NC-SA 4.0` (NonCommercial) conflict.
- **Survey added**: [docs/NYC_TLC_2020_2026_SURVEY.md](docs/NYC_TLC_2020_2026_SURVEY.md) covering all 327 NYC TLC files (`2020-01`..`2026-10`, 42.14 GB, 1.85B rows) and schema breaks.

### Post-merge Tagging & GitHub Release Publishing

Follow [docs/RELEASE_SOP.md](docs/RELEASE_SOP.md) for the full pre-tag dry-run, tagging, verification, and failure-recovery procedure.

After merging to `main`, run the pre-tag helper script (defaults to dry-run; pass `--execute` to create and push the tag):

```bash
git checkout main
git pull --ff-only
uv run python scripts/tag_release.py v0.1.0
uv run python scripts/tag_release.py v0.1.0 --execute
```

Pushing a semver tag (`v*.*.*`) triggers [`.github/workflows/release.yml`](.github/workflows/release.yml), which uses per-dataset matrix jobs + runner disk cleanup + `$RUNNER_TEMP` SSD cache + `--mem-limit 8GB` to deterministically build, SHA-256-verify, and upload all `release_asset` Parquet files (skipping Tier C `rebuild_only`), metadata JSONs, and a combined `SHA256SUMS.txt`. You can also dry-run it manually via `workflow_dispatch` with `dry_run=true` (the default).

Manual local export remains available as well:

```bash
uv run ltseq-datasets export-release-metadata \
  --snapshot v0.1.0 \
  --include-assets \
  --cache-dir ~/.cache/ltseq-benchmark-datasets \
  --out /tmp/ltseq-datasets-v0.1.0-release

gh release create v0.1.0 /tmp/ltseq-datasets-v0.1.0-release/* \
  --title "v0.1.0" \
  --notes "Pinned snapshot v0.1.0 with verified Tier D/B Parquet v2 + ZSTD release assets (< 2 GiB each, GH Archive Option 1A pseudonymized) and metadata/SHA256SUMS.txt. Tier C nyc_tlc_fhvhv_2025_h1/large is rebuild_only."
```
