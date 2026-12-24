# ltseq-benchmark-datasets

Independently versioned public benchmark dataset catalog, immutable manifests, deterministic preparation tools, and verification suite for [LTSeq](https://github.com/Lychee-Technology/ltseq).

> **Internal benchmarking only.** This repository owns dataset manifests, reproducible download/preparation scripts, provenance/attribution, and verification tests. Benchmark execution, expected operator results, and threshold policies remain in `Lychee-Technology/ltseq`. No upstream data files are redistributed here, and no public performance claims or new launch gates are made.

## Quickstart

Requires Python `>=3.13` and [`uv`](https://docs.astral.sh/uv/).

```bash
uv sync --group dev

# Inspect the catalog offline
uv run ltseq-datasets list
uv run ltseq-datasets check-catalog

# Fetch, prepare, and verify the small profile (100k rows, ~2 MB each variant)
uv run ltseq-datasets materialize nyc_tlc_yellow_2023 \
  --snapshot v0.1.0 \
  --profile small \
  --expected-manifest-digest abf03211273ba2f4442128bfe25683c275a222c96241bfe227af281a83bc900b \
  --cache-dir ~/.cache/ltseq-benchmark-datasets \
  --json

# Replay offline from verified cache (zero network access, fetch=0.0)
uv run ltseq-datasets materialize nyc_tlc_yellow_2023 \
  --snapshot v0.1.0 \
  --profile small \
  --offline \
  --expected-manifest-digest abf03211273ba2f4442128bfe25683c275a222c96241bfe227af281a83bc900b \
  --cache-dir ~/.cache/ltseq-benchmark-datasets \
  --json

# Run offline tests, lint, and format check
uv run --group dev pytest
uv run --group dev ruff check
uv run --group dev ruff format --check
```

Use `--profile large` to materialize the full January 2023 month (`3,066,766` rows, `~47.7 MB` raw download).

## CLI Commands

| Command | Purpose |
|---|---|
| `ltseq-datasets list [--snapshot ID] [--json]` | List snapshot directories and pinned dataset digests |
| `ltseq-datasets inspect <dataset_id> [--snapshot ID] [--expected-manifest-digest HEX]` | Print schema, source URLs, SHA-256 digests, profiles, and boundary stats |
| `ltseq-datasets digest <manifest_path>` | Compute the canonical SHA-256 digest of a manifest JSON file |
| `ltseq-datasets fetch <dataset_id> [--offline] [--cache-dir DIR]` | Fetch and verify raw upstream Parquet files |
| `ltseq-datasets prepare <dataset_id> --profile <name> [--offline] [--cache-dir DIR]` | Prepare and verify `original` and `ordered` variants from cache/network |
| `ltseq-datasets materialize <dataset_id> --profile <name> [--offline] [--cache-dir DIR]` | Alias for `prepare` (preferred entry point for `#599`) |
| `ltseq-datasets verify <dataset_id> --profile <name> [--cache-dir DIR]` | Re-verify cached prepared files against manifest digests and order rules |
| `ltseq-datasets check-catalog [--json]` | Validate every snapshot index and dataset manifest offline |

Failure exit codes: `0` success, `2` missing/invalid/corrupted/mismatched data (emits `suppress_comparison: true` and machine-readable `reason_code` when `--json` is passed), `1` unexpected internal/CLI error.

## Python API (for `Lychee-Technology/ltseq#599`)

```python
from pathlib import Path
from ltseq_datasets import DatasetCatalogError, materialize

try:
    report = materialize(
        catalog_root=Path("/path/to/ltseq-benchmark-datasets"),
        snapshot_id="v0.1.0",
        dataset_id="nyc_tlc_yellow_2023",
        profile_name="small",
        cache_dir=Path("/path/to/cache"),
        offline=True,
        expected_manifest_digest="abf03211273ba2f4442128bfe25683c275a222c96241bfe227af281a83bc900b",
    )
except DatasetCatalogError as exc:
    # Always includes exc.reason_code and exc.suppress_comparison == True
    print(exc.to_dict())
```

## Documentation

- [ATTRIBUTION.md](ATTRIBUTION.md) — data sources, terms of use, disclaimers, and no-redistribution policy
- [CHANGELOG.md](CHANGELOG.md) — snapshot release notes and tagging procedure
- [docs/SOURCE_EVALUATION.md](docs/SOURCE_EVALUATION.md) — evaluation of NYC TLC, Hugging Face mirror, and ClickBench `hits`
- [docs/MANIFEST_CONTRACT.md](docs/MANIFEST_CONTRACT.md) — manifest v1 schema, canonical digest, `#599` interface, and error codes
- [docs/METHODOLOGY.md](docs/METHODOLOGY.md) — deterministic selection, ordering, null handling, physical layout, sampling impact on `#602`, and separate preparation timing
- [manifests/README.md](manifests/README.md) — snapshot immutability policy

## License

Catalog code, scripts, manifests, and documentation in this repository are MIT-licensed ([LICENSE](LICENSE)). Upstream public datasets remain governed by their respective publishers' terms; see [ATTRIBUTION.md](ATTRIBUTION.md).
