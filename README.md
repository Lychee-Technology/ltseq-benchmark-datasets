# ltseq-benchmark-datasets

Independently versioned public benchmark dataset catalog, immutable manifests, deterministic preparation tools, and verification suite for [LTSeq](https://github.com/Lychee-Technology/ltseq).

> **Internal benchmarking only.** This repository owns dataset manifests, reproducible download/preparation scripts, provenance/attribution, and verification tests. Benchmark execution, expected operator results, and threshold policies remain in `Lychee-Technology/ltseq`. No upstream data files are redistributed here, and no public performance claims or new launch gates are made.

## Purpose

This repository exists to measure **performance changes across LTSeq versions** (cross-version regression tracking and optimization verification using identical, pinned inputs). It is **not** intended to compare LTSeq against other database or DataFrame products.

## Download & Canonical Conversion Pipeline

Beyond downloading and SHA-256-verifying upstream archives, `ltseq-datasets prepare` / `materialize` uses **DuckDB (`2.0.1`)** (with automatic out-of-core disk spilling and optional `--mem-limit`) to parse and normalize every supported source format (`parquet`, `gh_archive_ndjson_gz`, `wikimedia_pageviews_gz`) into unified **Parquet v2 (`PARQUET_VERSION V2`, `version="2.6"`) with ZSTD (`compression_level=3`)** and pinned row-group sizes (`16,384` for `small`, `65,536` for `large`). Both `original` and `ordered` variants are written in this canonical layout and verified for identical row membership via PyArrow; see [docs/METHODOLOGY.md](docs/METHODOLOGY.md) for format rationale and trade-offs.

## Snapshot `v0.1.0` Datasets

| Dataset ID | Source Format | Full Rows | Ordering (`ordered` variant) | License / Terms | Manifest Digest |
|---|---|---:|---|---|---|
| `nyc_tlc_yellow_2023` | `parquet` | 3,066,766 | `PULocationID ASC, tpep_pickup_datetime ASC, ...` | NYC Open Data / NYC.gov Terms | `2df8662b939b3b9d4e97738b60abc17786548105937a70379cd055065fbb8290` |
| `gh_archive_2024_01` | `gh_archive_ndjson_gz` (10-col metadata-only) | 1,093,939 | `actor_id ASC, created_at ASC, id ASC` | GH Archive (MIT/CC-BY-4.0), payload stripped | `9a051476a7e9d4cf243faaf0537581273ad3c0008007729c51f16bb27c7e5cdd` |
| `wikimedia_pageviews_2024_01` | `wikimedia_pageviews_gz` (5-col UTF-8) | 7,753,171 | `count_views DESC, domain_code ASC, page_title ASC, hour_ts ASC` | **CC0 1.0** (Public Domain) | `8cba7c3eeb86145f342752e3077014733d12ebbba2cdc270e3217d60e48c515d` |

Every dataset provides `small` (`100,000`-row `uniform_stride` slice) and `large` (`full`) profiles in both `original` and `ordered` variants with verified identical row membership. **ClickBench `hits` is excluded** due to its `CC BY-NC-SA 4.0` NonCommercial clause (see [docs/SOURCE_EVALUATION.md](docs/SOURCE_EVALUATION.md)).

## Quickstart

Requires Python `>=3.13` and [`uv`](https://docs.astral.sh/uv/).

```bash
uv sync --group dev

# Inspect the catalog offline
uv run ltseq-datasets list
uv run ltseq-datasets check-catalog

# Fetch, prepare, and verify a small profile (100k rows)
uv run ltseq-datasets materialize nyc_tlc_yellow_2023 \
  --snapshot v0.1.0 \
  --profile small \
  --expected-manifest-digest 2df8662b939b3b9d4e97738b60abc17786548105937a70379cd055065fbb8290 \
  --cache-dir ~/.cache/ltseq-benchmark-datasets \
  --json

# Replay offline from verified cache (zero network access, fetch=0.0)
uv run ltseq-datasets materialize nyc_tlc_yellow_2023 \
  --snapshot v0.1.0 \
  --profile small \
  --offline \
  --expected-manifest-digest 2df8662b939b3b9d4e97738b60abc17786548105937a70379cd055065fbb8290 \
  --cache-dir ~/.cache/ltseq-benchmark-datasets \
  --json

# Run offline tests, lint, and format check
uv run --group dev pytest
uv run --group dev ruff check
uv run --group dev ruff format --check
```

Replace the dataset ID and `--expected-manifest-digest` to materialize `gh_archive_2024_01` or `wikimedia_pageviews_2024_01`, and use `--profile large` for the full profile.

## CLI Commands

| Command | Purpose |
|---|---|
| `ltseq-datasets list [--snapshot ID] [--json]` | List snapshot directories and pinned dataset digests |
| `ltseq-datasets inspect <dataset_id> [--snapshot ID] [--expected-manifest-digest HEX]` | Print schema, source URLs, SHA-256 digests, profiles, and boundary stats |
| `ltseq-datasets digest <manifest_path>` | Compute the canonical SHA-256 digest of a manifest JSON file |
| `ltseq-datasets fetch <dataset_id> [--offline] [--cache-dir DIR]` | Fetch and verify raw upstream source files |
| `ltseq-datasets prepare <dataset_id> --profile <name> [--offline] [--cache-dir DIR]` | Prepare and verify `original` and `ordered` variants from cache/network |
| `ltseq-datasets materialize <dataset_id> --profile <name> [--offline] [--cache-dir DIR]` | Alias for `prepare` (preferred entry point for `#599`) |
| `ltseq-datasets verify <dataset_id> --profile <name> [--cache-dir DIR]` | Re-verify cached prepared files against manifest digests and order rules |
| `ltseq-datasets check-catalog [--json]` | Validate every snapshot index and dataset manifest offline |
| `ltseq-datasets export-release-metadata --snapshot ID --out DIR [--json]` | Export metadata-only GitHub Release assets (source URLs, tool versions, Parquet SHA-256 digests; no data files) |

Failure exit codes: `0` success, `2` missing/invalid/corrupted/mismatched data (emits `suppress_comparison: true` and machine-readable `reason_code` when `--json` is passed), `1` unexpected internal/CLI error.

## Python API (for `Lychee-Technology/ltseq#599`)

```python
from pathlib import Path
from ltseq_datasets import DatasetCatalogError, materialize

try:
    report = materialize(
        catalog_root=Path("/path/to/ltseq-benchmark-datasets"),
        snapshot_id="v0.1.0",
        dataset_id="gh_archive_2024_01",
        profile_name="small",
        cache_dir=Path("/path/to/cache"),
        offline=True,
        expected_manifest_digest="9a051476a7e9d4cf243faaf0537581273ad3c0008007729c51f16bb27c7e5cdd",
    )
except DatasetCatalogError as exc:
    # Always includes exc.reason_code and exc.suppress_comparison == True
    print(exc.to_dict())
```

## Documentation

- [ATTRIBUTION.md](ATTRIBUTION.md) — data sources, terms of use, disclaimers, and no-redistribution policy
- [CHANGELOG.md](CHANGELOG.md) — snapshot release notes and tagging procedure
- [docs/SOURCE_EVALUATION.md](docs/SOURCE_EVALUATION.md) — source selection rationale and ClickBench removal
- [docs/NYC_TLC_2020_2026_SURVEY.md](docs/NYC_TLC_2020_2026_SURVEY.md) — empirical survey of all 327 NYC TLC files (`2020-01`..`2026-10`) and schema breaks
- [docs/MANIFEST_CONTRACT.md](docs/MANIFEST_CONTRACT.md) — manifest v1 schema, canonical digest, `#599` interface, and error codes
- [docs/METHODOLOGY.md](docs/METHODOLOGY.md) — deterministic selection, ordering, null handling, physical layout, sampling impact on `#602`, and separate preparation timing
- [manifests/README.md](manifests/README.md) — snapshot immutability policy

## License

Catalog code, scripts, manifests, and documentation in this repository are MIT-licensed ([LICENSE](LICENSE)). Upstream public datasets remain governed by their respective publishers' terms; see [ATTRIBUTION.md](ATTRIBUTION.md).
