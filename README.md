# ltseq-benchmark-datasets

Independently versioned public benchmark dataset catalog, immutable manifests, deterministic preparation tools, and verification suite for [LTSeq](https://github.com/Lychee-Technology/ltseq).

> **Internal benchmarking only.** This repository owns dataset manifests, reproducible download/preparation scripts, provenance/attribution, and verification tests. Benchmark execution, expected operator results, and threshold policies remain in `Lychee-Technology/ltseq`. No data files or credentials are committed to Git, and no public performance claims or new launch gates are made.

## Purpose

This repository exists to measure **performance changes across LTSeq versions** (cross-version regression tracking and optimization verification using identical, pinned inputs). It is **not** intended to compare LTSeq against other database or DataFrame products.

## Tiered Distribution Model

| Tier | Distribution | Purpose | Release Limit Policy |
|---|---|---|---|
| **D** | `release_asset` (GitHub Releases + rebuildable) | Daily regression & smoke checks (`small` 100k slices + compact full datasets) | Every asset strictly `< 2 GiB` |
| **B** | `release_asset` (GitHub Releases + rebuildable) | Algorithm/SIMD & parallel scan proof (~49M rows — signal far above runtime noise) | Every asset strictly `< 2 GiB` (Tier A preloads Tier B into memory) |
| **C** | `rebuild_only` (local script rebuild + JSON config cache reuse) | Peak RSS, memory scaling & spill stress (~121M rows, ~2.7–2.9 GiB/variant) | Not uploaded to GitHub Releases |

By default, `ltseq-datasets materialize` checks local cache / JSON config overrides first, then downloads verified `release_asset` Parquet files from GitHub Releases (checking exact `size_bytes` and `file_sha256`), and falls back to DuckDB rebuild only for `rebuild_only` profiles or when `--rebuild-from-source` is passed.

## Snapshot `v0.1.0` Datasets

Canonical `snapshot_digest`: `a872c420bc5110241cda8488379ca35a42ba76a5047f3cc91d063c1edf4f2d63` (24 `release_asset` Parquet files totaling `4.16 GiB`, largest single asset `988.5 MiB`).

| Dataset ID | Source Format | Full Rows | Large Tier / Dist | Large `original` / `ordered` | Ordering (`ordered` variant) | Manifest Digest |
|---|---|---:|---|---|---|---|
| `nyc_tlc_yellow_2023` | `parquet` | 3,066,766 | **D** / `release_asset` | 51.1 MB / 41.2 MB | `PULocationID ASC, tpep_pickup_datetime ASC, ...` | `b94e09c8dc2f6593a427ab02d783fc472a6b6c173fa3f93182123f8e96913786` |
| `gh_archive_2024_01` | `gh_archive_ndjson_gz` (10-col, Option 1A pseudonymized) | 1,093,939 | **D** / `release_asset` | 21.6 MB / 16.7 MB | `actor_id ASC, created_at ASC, id ASC` | `584c8f3c2163b6cfd5e200bd6d3d37e7dcadcaf37295cc7ed7d3a7f13548c385` |
| `wikimedia_pageviews_2024_01` | `wikimedia_pageviews_gz` (5-col UTF-8, **CC0 1.0**) | 7,753,171 | **D** / `release_asset` | 68.4 MB / 72.7 MB | `count_views DESC, domain_code ASC, page_title ASC, hour_ts ASC` | `58be4f8ccfe6d28cbaea12a7c8b4b356b804a0c93325fe58cb5166e73b9b49f0` |
| `nyc_tlc_yellow_2025` | `parquet` (12 monthly files, uniform 20-col era #4) | 48,722,602 | **B** / `release_asset` | 794.4 MB / 686.8 MB | `PULocationID ASC, tpep_pickup_datetime ASC, tpep_dropoff_datetime ASC` | `3fd69f6c4927cc758e8b71f0320b137e0bcea6df708a150ef8f16c611fcc7ade` |
| `wikimedia_pageviews_2024_01_6h` | `wikimedia_pageviews_gz` (6 hourly files, **CC0 1.0**) | 48,928,827 | **B** / `release_asset` | 425.8 MB / 352.3 MB | `count_views DESC, domain_code ASC, page_title ASC, hour_ts ASC` | `85ae5bac803b7e9d88bef7a59b8d52ac89f7cbac18d4c36d3b5e01f46eddcfc5` |
| `nyc_tlc_fhvhv_2025_h1` | `parquet` (6 monthly files, uniform 25-col era #4) | 120,995,191 | **B** `medium` (35M `release_asset`: 1.04 GB / 872.5 MB) · **C** `large` (`rebuild_only`) | 3.10 GB / 2.91 GB | `PULocationID ASC, pickup_datetime ASC, dropoff_datetime ASC` | `96609bb8d859f65e467918b8e19c8ad915d8194491d06222d32de64833bfc2f0` |

Every dataset also provides a `small` (`100,000`-row `uniform_stride`, Tier **D** `release_asset`) profile in both `original` and `ordered` variants with verified identical row membership. **ClickBench `hits` is excluded** due to its `CC BY-NC-SA 4.0` NonCommercial clause (see [docs/SOURCE_EVALUATION.md](docs/SOURCE_EVALUATION.md)).

## GH Archive Privacy Mitigation (Option 1A)

During preparation of `gh_archive_2024_01`, `payload` bodies are dropped and all user/repo/org/event identifiers are deterministically pseudonymized (`method: "gh_archive_pseudonymize_v1"`):
- **Pseudonymized**: `id` (sequential surrogate `1..N`), `actor_id`/`repo_id`/`org_id` (salted `DENSE_RANK` surrogate integers, preserving exact `NULL`s on `org_id`), `actor_login` (`actor_<hex12>`), `org_login` (`org_<hex12>`, preserving `NULL`s), and `repo_name` (`owner_<hex12>/repo_<hex12>`, preserving shared-owner prefix structure).
- **Preserved verbatim**: `event_type`, `public`, and real `created_at` (no timestamp shift, since the source window is public).

## Download & Canonical Conversion Pipeline

`ltseq-datasets prepare` / `materialize` uses **DuckDB (`2.0.1`)** as its sole runtime dependency (with default `4GB` `memory_limit`, automatic `MemAvailable`/cgroup cap on smaller hosts, out-of-core disk spilling, and optional `--mem-limit` override) to parse, sample, sort, pseudonymize, verify, hash, and write unified **Parquet v2 (`PARQUET_VERSION V2`, `version="2.6"`) with ZSTD (`compression_level=3`)** and pinned row-group sizes (`16,384` for `small`, `65,536` for Tier D `large`, `131,072` for Tier B `medium`/`large` and Tier C `large`). A per-file `uniform_stride` pushdown keeps `small` and `medium` materialization fast even on 121M-row Tier C datasets, while all variants flow through `_union_tagged_sql` + `ORDER BY` tie-breakers for exact row-group boundaries and thread-count-independent output bytes.

## Quickstart & JSON Config Tier C Cache Reuse

Requires Python `>=3.13` and [`uv`](https://docs.astral.sh/uv/).

```bash
uv sync --group dev

# Optional: configure local cache & Tier C skip-build behavior (gitignored)
cp ltseq-datasets.config.example.json ltseq-datasets.config.json

# Inspect the catalog offline
uv run ltseq-datasets list
uv run ltseq-datasets check-catalog

# Materialize a Tier D/B dataset (prefers verified GitHub Release asset)
uv run ltseq-datasets materialize nyc_tlc_yellow_2025 \
  --snapshot v0.1.0 \
  --profile large \
  --expected-manifest-digest 3fd69f6c4927cc758e8b71f0320b137e0bcea6df708a150ef8f16c611fcc7ade \
  --json

# Force deterministic rebuild from upstream raw source (bypass Release asset)
uv run ltseq-datasets materialize gh_archive_2024_01 \
  --snapshot v0.1.0 \
  --profile small \
  --rebuild-from-source \
  --json

# Reuse prebuilt local Tier C files via ltseq-datasets.config.json (env vars are ignored)
# {
#   "skip_build_tiers": ["C"],
#   "verify_mode": "sha256",
#   "local_files": {
#     "nyc_tlc_fhvhv_2025_h1": {
#       "large": {
#         "original": "/mnt/ssd/fhvhv_original.parquet",
#         "ordered": "/mnt/ssd/fhvhv_ordered.parquet"
#       }
#     }
#   }
# }
uv run ltseq-datasets materialize nyc_tlc_fhvhv_2025_h1 \
  --snapshot v0.1.0 \
  --profile large \
  --config ltseq-datasets.config.json \
  --json

# Run offline tests, lint, and format check
uv run --group dev pytest
uv run --group dev ruff check
uv run --group dev ruff format --check
```

## CLI Commands

| Command | Purpose |
|---|---|
| `ltseq-datasets list [--snapshot ID] [--json]` | List snapshot directories and pinned dataset digests |
| `ltseq-datasets inspect <dataset_id> [--snapshot ID] [--expected-manifest-digest HEX]` | Print schema, tiers, distribution, Release URLs, anonymization, and boundary stats |
| `ltseq-datasets digest <manifest_path>` | Compute the canonical SHA-256 digest of a manifest JSON file |
| `ltseq-datasets fetch <dataset_id> [--offline] [--cache-dir DIR] [--config FILE]` | Fetch and verify raw upstream source files |
| `ltseq-datasets prepare / materialize <dataset_id> --profile <name> [--offline] [--skip-build] [--rebuild-from-source] [--verify-mode full\|sha256] [--mem-limit SIZE] [--config FILE]` | Resolve from local cache/override, verified GitHub Release asset, or DuckDB rebuild |
| `ltseq-datasets verify <dataset_id> --profile <name> [--verify-mode full\|sha256] [--mem-limit SIZE] [--config FILE]` | Re-verify cached/overridden prepared files against manifest digests |
| `ltseq-datasets check-catalog [--json]` | Validate every snapshot index, manifest invariant, `< 2 GiB` Release limit, and unique asset filenames |
| `ltseq-datasets export-release-metadata --snapshot ID --out DIR [--include-assets] [--cache-dir DIR] [--json]` | Export metadata (and with `--include-assets`, verified `release_asset` Parquet files while skipping `rebuild_only` profiles) |

Failure exit codes: `0` success, `2` missing/invalid/corrupted/mismatched data (emits `suppress_comparison: true` and machine-readable `reason_code` when `--json` is passed), `1` unexpected internal/CLI error.

## Python API (for `Lychee-Technology/ltseq#599`)

```python
from pathlib import Path
from ltseq_datasets import DatasetCatalogError, load_config, materialize

# Optional: load a JSON config file explicitly (env vars are ignored).
# materialize() never auto-discovers config files on disk.
cfg = load_config(config_file=Path("/path/to/ltseq-datasets.config.json"))

try:
    report = materialize(
        catalog_root=Path("/path/to/ltseq-benchmark-datasets"),
        snapshot_id="v0.1.0",
        dataset_id="gh_archive_2024_01",
        profile_name="small",
        config=cfg,
        offline=True,
        verify_mode="full",
        expected_manifest_digest="584c8f3c2163b6cfd5e200bd6d3d37e7dcadcaf37295cc7ed7d3a7f13548c385",
    )
except DatasetCatalogError as exc:
    # Always includes exc.reason_code and exc.suppress_comparison == True
    print(exc.to_dict())
```

## Documentation

- [ATTRIBUTION.md](ATTRIBUTION.md) — data sources, terms of use, Option 1A GH Archive pseudonymization, and takedown notice
- [CHANGELOG.md](CHANGELOG.md) — snapshot release notes and automated GitHub Actions / manual Release publishing procedure
- [docs/RELEASE_SOP.md](docs/RELEASE_SOP.md) — end-to-end tagging and release publishing SOP (paired with [`scripts/tag_release.py`](scripts/tag_release.py))
- [`.github/workflows/release.yml`](.github/workflows/release.yml) — tag-triggered / `workflow_dispatch` matrix workflow to build, verify, and upload Tier D/B Release assets (`dry_run` supported; keeps daily PR CI offline-only)
- [docs/SOURCE_EVALUATION.md](docs/SOURCE_EVALUATION.md) — source selection rationale and ClickBench removal
- [docs/NYC_TLC_2020_2026_SURVEY.md](docs/NYC_TLC_2020_2026_SURVEY.md) — empirical survey of all 327 NYC TLC files (`2020-01`..`2026-10`) and schema breaks
- [docs/MANIFEST_CONTRACT.md](docs/MANIFEST_CONTRACT.md) — manifest v1 schema, JSON config contract, canonical digests, `#599` interface, and error codes
- [docs/METHODOLOGY.md](docs/METHODOLOGY.md) — deterministic selection, ordering, null handling, physical layout, sampling impact on `#602`, and separate preparation timing
- [manifests/README.md](manifests/README.md) — snapshot immutability policy

## License

Catalog code, scripts, manifests, and documentation in this repository are MIT-licensed ([LICENSE](LICENSE)). Upstream public datasets remain governed by their respective publishers' terms; see [ATTRIBUTION.md](ATTRIBUTION.md).
