# LTSeq Benchmark Datasets

[![CI](https://github.com/Lychee-Technology/ltseq-benchmark-datasets/actions/workflows/ci.yml/badge.svg)](https://github.com/Lychee-Technology/ltseq-benchmark-datasets/actions/workflows/ci.yml)
[![Code license: MIT](https://img.shields.io/badge/code-MIT-blue.svg)](LICENSE)

Prepare and verify the same Parquet inputs across [LTSeq](https://github.com/Lychee-Technology/ltseq) versions. A change in row selection, sort order or file layout can change scan times. Independently versioned snapshots pin all three so you can hold the input constant while testing an LTSeq change.

**Internal LTSeq benchmarking only.** This catalog supplies public data, preparation tools, attribution and integrity checks. LTSeq owns benchmark execution, operator correctness expectations, performance thresholds, regression decisions and release policy. This project makes no cross-product comparisons or public performance claims.

[Quick start](#quick-start) · [Catalog](#dataset-catalog) · [Ordering](#variants-and-ordering) · [CLI](#cli-reference) · [Python](#python-api) · [Documentation](#documentation) · [Contributing](#contributing)

## Quick start

### 1. Install and explore

Use Git, Python **3.13+** and [uv](https://docs.astral.sh/uv/). Cloning and installing uncached dependencies require network access. The lockfile supplies DuckDB; no database server or development dependencies are required.

```bash
git clone https://github.com/Lychee-Technology/ltseq-benchmark-datasets.git
cd ltseq-benchmark-datasets
uv sync --frozen --no-dev
uv run --frozen --no-dev ltseq-datasets list
uv run --frozen --no-dev ltseq-datasets check-catalog
```

The last two commands work offline after setup. They list snapshots and validate the index, manifest digests and catalog rules without downloading or checking any Parquet files.

### 2. Prepare 100,000 taxi trips

> [!IMPORTANT]
> The `v0.1.0` manifests define 24 release assets. At the time of writing, [GitHub Releases](https://github.com/Lychee-Technology/ltseq-benchmark-datasets/releases) lists no public release for this snapshot. A missing asset stops the default download. Use the explicit source rebuild below for the first run.

January 2023 yellow taxi trips have the smallest source download in this snapshot: **47.7 MB** over HTTPS on a cold cache. Allow another **3.7 MB** for both prepared files plus temporary workspace.

```bash
uv run --frozen --no-dev ltseq-datasets materialize nyc_tlc_yellow_2023 \
  --snapshot v0.1.0 --profile small --rebuild-from-source --json
```

The command checks the source size and SHA-256, builds `original` and `ordered`, then fully verifies both. Read `variants.original.path` and `variants.ordered.path` in the JSON report for the files under `~/.cache/ltseq-benchmark-datasets/prepared/` by default.

### 3. Verify the cached files

```bash
uv run --frozen --no-dev ltseq-datasets verify nyc_tlc_yellow_2023 \
  --snapshot v0.1.0 --profile small --json
```

Look for these lines in the report (excerpt):

```text
  "reason_code": null,
  "status": "ok",
  "suppress_comparison": false,
```

For subsequent runs, omit `--rebuild-from-source` from `materialize` to reuse verified files. Add `--skip-build` to require local prepared files.

## Dataset catalog

The [v0.1.0 index](manifests/snapshots/v0.1.0/snapshot.json) pins six dataset manifests. Each ID below links to its sources, schema, sort keys and checksums. **Rows and sizes are for `large`**. Sizes are approximate decimal MB (1 MB = 1,000,000 bytes), shown as **original / ordered** for prepared Parquet.

| Dataset ID | Source window | Rows | Tier | Parquet (MB) |
|---|---|---:|:---:|---:|
| [`nyc_tlc_yellow_2023`](manifests/snapshots/v0.1.0/nyc_tlc_yellow_2023.json) | Yellow taxis, Jan 2023 | 3,066,766 | D | 51.1 / 41.2 |
| [`gh_archive_2024_01`](manifests/snapshots/v0.1.0/gh_archive_2024_01.json) | GitHub events, 4 hours | 1,093,939 | D | 21.6 / 16.7 |
| [`wikimedia_pageviews_2024_01`](manifests/snapshots/v0.1.0/wikimedia_pageviews_2024_01.json) | Pageviews, 1 hour | 7,753,171 | D | 68.4 / 72.7 |
| [`nyc_tlc_yellow_2025`](manifests/snapshots/v0.1.0/nyc_tlc_yellow_2025.json) | Yellow taxis, full year 2025 | 48,722,602 | B | 794.4 / 686.8 |
| [`wikimedia_pageviews_2024_01_6h`](manifests/snapshots/v0.1.0/wikimedia_pageviews_2024_01_6h.json) | Pageviews, 6 hours | 48,928,827 | B | 425.8 / 352.3 |
| [`nyc_tlc_fhvhv_2025_h1`](manifests/snapshots/v0.1.0/nyc_tlc_fhvhv_2025_h1.json) | High-volume for-hire trips, Jan–Jun 2025 | 120,995,191 | C | 3,099.9 / 2,914.0 |

All event and pageview windows start at 12:00 UTC on January 15, 2024. Every dataset also has a Tier D `small` profile. Only high-volume for-hire vehicles (FHVHV) have a `medium` profile.

### Choosing a dataset

| Goal | Start with | What to examine |
|---|---|---|
| Daily smoke and regression checks (D) | Yellow 2023 `small` or a compact D `large` | 100,000 sampled rows or a full window of 1–8 million rows |
| Order-sensitive algorithms | Yellow 2023 or GH Archive `large` | Pickup-location runs or event sequences per actor |
| Parallel scans and grouping (B) | Yellow 2025 or six-hour pageviews `large` | About 49 million rows; compare 20 trip columns with five columns including multilingual text |
| Wide scans (B) | FHVHV `medium` | 35 million rows, 25 columns, 1,036.5 / 872.5 MB prepared |
| Memory pressure and spill (C) | FHVHV `large` | About 121 million rows; budget 2.95 GB raw and 6.01 GB prepared, plus staging and spill space |

**Tiers D and B** use `release_asset` (each file strictly below 2 GiB) and can be rebuilt. **Tier C** is `rebuild_only`: build locally or [reuse existing files](#configuration-and-local-cache).

A source rebuild fetches all pinned source files even for `small`. Check `inspect` before starting; compressed file size alone does not predict peak memory.

## Variants and ordering

A **snapshot** versions the catalog independently of LTSeq. A **dataset ID** identifies a particular source window. Its **profile** selects rows: `large` includes all rows, while `small` and `medium` select evenly spaced positions across the source using a deterministic stride.

Within a snapshot, dataset and profile, both **variants** share the same schema and rows, including duplicate counts. Each is a separate Parquet file with its own checksum.

| Variant | Physical row order | Yellow 2023 `small`: consecutive runs of `PULocationID` |
|---|---|---:|
| `original` | Selected, transformed rows in source file and row order | 96,661 |
| `ordered` | Selected rows sorted by the manifest keys | 220 |

A run is a consecutive group of equal values. In this example, sorting brings all trips from each pickup area together. Compare the pair to study group boundaries, sequential access or the need for a sort. For a cross-version timing comparison, keep the variant fixed: compression and file size can change with order.

`ordered` puts nulls last on every key and breaks ties by source file index, then source row index.

- **NYC trips:** pickup location, pickup time and drop-off time ascending, with additional keys for Yellow 2023.
- **GH Archive:** `actor_id`, `created_at`, `id` ascending.
- **Pageviews:** `count_views` descending, then `domain_code`, `page_title`, `hour_ts` ascending.

See [Methodology](docs/METHODOLOGY.md) for complete keys, sampling and row-group sizes.

## How it works

```mermaid
flowchart TD
    S[Public sources] -->|Check size and SHA-256| B[Local DuckDB preparation]
    B --> P[Staged Parquet]
    R[GitHub Releases] -->|When published| P
    M[Versioned manifest] --> B
    M --> V[Verify variants]
    P --> V
    L[Local files or cache] --> V
    V -->|New files| C[Prepared cache]
    C --> T[LTSeq benchmarks]
    V -->|Reuse verified paths| T
```

Maintainers select public sources, record provenance and pin source bytes, transformations and expected outputs in manifests. DuckDB converts Parquet, compressed event JSON and compressed pageview text to Parquet v2 with Zstandard compression. The [release workflow](.github/workflows/release.yml) builds and verifies eligible files before publication.

`materialize` and `prepare` resolve **both variants**, with these rules:

1. For each variant, verify its `local_files` override if configured; otherwise check the prepared cache. A missing override or failed verification stops the run.
2. For missing cache entries, `--skip-build` stops immediately. Otherwise, `release_asset` defaults to the manifest URL. A failed download or integrity check never triggers a source rebuild.
3. For `rebuild_only` or `prefer_release: false`, build missing files from verified raw inputs. `--offline` blocks downloads but permits a rebuild from cached sources when the rebuild path is selected.
4. `--rebuild-from-source` bypasses prepared files, release URLs and configured skip rules for the whole profile. It reuses verified raw inputs and replaces prepared cache files after verification. It conflicts with explicit `--skip-build`.

## Reproducibility and verification

For each LTSeq version under test:

1. **Pin the catalog checkout.** Record `git rev-parse HEAD` and verify that commit separately. Save `list --json` for the snapshot ID, canonical index SHA-256 (`snapshot_digest`) and each canonical `manifest_digest`. Pass the recorded digest with `--expected-manifest-digest` to reject drift.
2. **Identify the file.** Save the dataset ID, profile, variant, byte count and `file_sha256`. Keep the JSON report with `tool_versions` and verification mode. Rebuilds require the manifest's DuckDB version (`2.0.1` for `v0.1.0`).
3. **Check before timing.** Use `verify` on the same files. Exclude download, preparation and verification times from LTSeq measurements. Identical inputs alone cannot guarantee identical timings.

Both `--verify-mode` options check file size, SHA-256, schema, row count and row-group count.

- **`full`** (default) also recomputes `row_multiset_digest` (membership including duplicates), `row_order_digest` (sequence) and boundary statistics, and checks sorted keys.
- **`sha256`** uses the manifest's row digests and statistics after checking bytes and metadata for local or downloaded files. Fresh source builds always get full verification.

## CLI reference

Run `uv run --frozen --no-dev ltseq-datasets --help` from the checkout. Append `--help` to a subcommand for its flags. Below, `ID` is a dataset ID and `NAME` is a profile. Dataset commands default to `--snapshot v0.1.0`.

| Subcommand | Task |
|---|---|
| `list --json` | List snapshots and full digests |
| `check-catalog` | Validate all local indexes and manifests |
| `inspect ID` | Check source sizes, profiles, tiers, URLs and variant statistics |
| `digest FILE` | Compute the canonical SHA-256 of a JSON manifest |
| `fetch ID` | Download and verify all raw sources; use `--offline` to check cached sources only |
| `materialize ID --profile NAME` | Resolve and verify the pair; `prepare` uses the same handler |
| `verify ID --profile NAME` | Check existing files without fetching or building |
| `export-release-metadata --out DIR` | Export metadata; `--include-assets` also verifies and copies eligible cached files |

## Python API

After the quick start, run this from the repository root with `uv run --frozen --no-dev python`. It requires the local pair and prints the ordered Parquet path.

```python
from pathlib import Path
from ltseq_datasets import load_config, materialize

root = Path.cwd()
report = materialize(
    catalog_root=root,
    snapshot_id="v0.1.0",
    dataset_id="nyc_tlc_yellow_2023",
    profile_name="small",
    expected_manifest_digest="b94e09c8dc2f6593a427ab02d783fc472a6b6c173fa3f93182123f8e96913786",
    config=load_config(catalog_root=root),
    skip_build=True,
)
print(report["variants"]["ordered"]["path"])
```

`materialize()` returns a dictionary. It does no config discovery itself; the explicit `load_config` call above matches CLI discovery. Keyword overrides take precedence. Catch `ltseq_datasets.DatasetCatalogError` for catalog failures and use `exc.to_dict()` to report the reason and suppress comparison.

## Configuration and local cache

The default cache is `~/.cache/ltseq-benchmark-datasets/`. It holds raw sources by hash, prepared files by snapshot, dataset, digest prefix, profile and variant, and JSON receipts under `receipts/`. Use `--cache-dir` to move new work to another disk.

For commands that load settings, `--config FILE` selects one JSON file. Otherwise the CLI checks `ltseq-datasets.config.json` in the catalog root, then `~/.config/ltseq-benchmark-datasets/config.json`, taking the first match. CLI flags override JSON, then built-in defaults apply. Dataset settings ignore environment variables and `.env`. JSON paths resolve relative to the config file; CLI paths resolve from the working directory.

Minimal example to prevent accidental Tier C builds:

```json
{"skip_build_tiers": ["C"]}
```

Use `skip_build` for all profiles or `skip_build_datasets` for selected IDs. Other settings include `cache_dir`, `offline`, `prefer_release`, `verify_mode`, `local_files` and `mem_limit`. The CLI defaults to a DuckDB memory limit of `4GB`; adjust with `--mem-limit` and leave disk space for `.duckdb_spill`. The [example configuration](ltseq-datasets.config.example.json) selects `sha256` and skips Tier C builds.

<details>
<summary>Reuse a Tier C pair outside the cache</summary>

Save this as `ltseq-datasets.config.json` in the checkout, replacing both example paths with your verified files:

```json
{
  "skip_build_tiers": ["C"],
  "verify_mode": "sha256",
  "local_files": {
    "nyc_tlc_fhvhv_2025_h1": {
      "large": {
        "original": "/mnt/ssd/fhvhv_original.parquet",
        "ordered": "/mnt/ssd/fhvhv_ordered.parquet"
      }
    }
  }
}
```

```bash
uv run --frozen --no-dev ltseq-datasets materialize nyc_tlc_fhvhv_2025_h1 \
  --snapshot v0.1.0 --profile large --config ltseq-datasets.config.json --skip-build --json
```

</details>

### Troubleshooting

Add `--json` for structured catalog errors (`reason_code`, `suppress_comparison: true`, exit 2). Unexpected internal errors exit 1. Argument parsing errors exit 2 and print usage.

| Symptom | What to check |
|---|---|
| `SOURCE_UNAVAILABLE` | Check the URL from `inspect` and network access. For an unpublished asset, check raw sizes before explicitly rebuilding. |
| `CACHE_MISSING_OFFLINE` | Check override paths, cache location and skip rules. Both variants are required for local replay. |
| `INVALID_MANIFEST` | Compare the ID and profile with `list` and `inspect`. Check the config filename, JSON keys and paths. |
| Digest or schema mismatch | Stop comparisons. Check the pinned checkout and file paths. Retry in a clean cache after correcting overrides; report changed upstream bytes. |

## Documentation

| Reader | Task | Reference |
|---|---|---|
| Consumer | Understand sampling, order and timing | [Methodology](docs/METHODOLOGY.md) |
| Consumer | Integrate the API, cache and error handling | [Manifest contract](docs/MANIFEST_CONTRACT.md) |
| Contributor | Evaluate provenance, usage terms and schema changes | [Attribution](ATTRIBUTION.md) · [Source evaluation](docs/SOURCE_EVALUATION.md) · [NYC TLC survey](docs/NYC_TLC_2020_2026_SURVEY.md) |
| Contributor | Define a new snapshot | [Immutability policy](manifests/README.md) · [JSON Schema](manifests/schema/manifest.v1.schema.json) |
| Maintainer | Check release history or publish a snapshot | [Changelog](CHANGELOG.md) · [Release procedure](docs/RELEASE_SOP.md) · [Tag helper](scripts/tag_release.py) |

## Contributing

Propose real public datasets from primary publishers or established platforms with traceable provenance. Describe the workload, stable download URLs, access requirements, data quality, privacy risks, terms, attribution and redistribution constraints. Include source and prepared sizes, memory and disk needs, deterministic selection and ordering rules, and integrity metadata.

Improvements to source metadata, converters, verification tests and documentation are welcome. Add offline fixtures for preparation changes. **Keep tagged snapshots immutable.** Add a new snapshot for new sources or changes to bytes, schema, privacy transformations, selection, order or layout. Keep raw and prepared datasets, generated artifacts, caches, local config and credentials out of Git.

Run the [CI checks](.github/workflows/ci.yml) from the repository root:

```bash
uv sync --frozen --group dev
uv run --frozen --group dev pytest
uv run --frozen --group dev ruff check
uv run --frozen --group dev ruff format --check
uv run --frozen --group dev ltseq-datasets check-catalog
```

## License and attribution

The [MIT license](LICENSE) covers repository code, scripts, manifests and documentation. Upstream terms govern the data. Public access alone grants no blanket permission to redistribute or reuse datasets. Review [Data attribution and terms](ATTRIBUTION.md) before use or redistribution.

- **NYC Taxi and Limousine Commission:** NYC Open Data and NYC.gov terms apply to trip records.
- **Wikimedia Foundation Analytics:** hourly pageviews are dedicated under CC0 1.0.
- **GH Archive:** the public GitHub event stream has no uniform open data license. Only the derived structural metadata is designated for distribution here. Preparation drops payloads and pseudonymizes event, user, repository and organization identifiers. Real timestamps, event types and visibility remain. Records can still be linked to public source events.

## Support

Use [GitHub Issues](https://github.com/Lychee-Technology/ltseq-benchmark-datasets/issues) for upstream outages, verification failures, dataset proposals or derived asset removal requests. For reproducible failures, include the snapshot, dataset ID, profile, command and reason code. Redact credentials and private paths.
