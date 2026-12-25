# Manifest v1 Contract & Integration Interface

This document specifies the interface between `ltseq-benchmark-datasets` and consumers such as `Lychee-Technology/ltseq#599` for **cross-version LTSeq performance comparison** (not cross-product comparison).

All supported upstream source formats (`parquet`, `gh_archive_ndjson_gz`, `wikimedia_pageviews_gz`) are parsed, converted, optionally pseudonymized, verified, and hashed by **DuckDB `2.0.1`** (sole runtime dependency, with `MemAvailable`/cgroup-aware out-of-core disk spilling and optional `--mem-limit`) into canonical **Parquet v2 (`PARQUET_VERSION V2`, `version="2.6"`) with ZSTD (`compression_level=3`)** and pinned row-group sizes. `tool_versions` pins `catalog_package`, `python`, and `duckdb`.

## Schema & Immutability

- JSON Schema: [`manifests/schema/manifest.v1.schema.json`](../manifests/schema/manifest.v1.schema.json).
- Snapshots live under `manifests/snapshots/<snapshot_id>/` (e.g., `v0.1.0`), each containing:
  - `snapshot.json`: lists every dataset manifest in the snapshot and pins its canonical `manifest_digest`.
  - `<dataset_id>.json`: complete dataset manifest (`manifest_version: 1`, `category: "public_real"`, optional `anonymization`, provenance, pinned upstream sources, exact Arrow schema, canonical physical layout, profiles with `tier` and `distribution`, variants with optional `release_asset_url`, boundary stats, and tool versions).
- Supported profile fields:
  - `tier`: `"A" | "B" | "C" | "D"` (defaults to `"D"` if omitted in legacy fixtures).
  - `distribution`: `"release_asset" | "rebuild_only"`.
    - When `"release_asset"`: every variant **must** have `size_bytes < 2 * 1024**3` (GitHub Release `2 GiB` hard limit) and a non-null `release_asset_url` ending with `/<filename>`. `validate_catalog` also forbids duplicate release filenames across datasets in the same snapshot.
    - When `"rebuild_only"`: every variant **must** set `release_asset_url: null`.
- Supported `anonymization` block (optional):
  - `method`: `"gh_archive_pseudonymize_v1"`
  - `salt`: deterministic public salt string
  - `preserved_columns` and `pseudonymized_columns` (must exist in `schema` and be disjoint)
- Released snapshots are **immutable**. Any change to upstream source bytes, anonymization, selection, ordering, layout, or schema requires a new snapshot directory.

## Canonical Manifest Digest

```python
digest = sha256(
    json.dumps(manifest_dict, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode(
        "utf-8"
    )
).hexdigest()
```

Consumers pin **both**:
1. The Git commit SHA (or annotated release tag, e.g., `v0.1.0`) of `ltseq-benchmark-datasets`.
2. The canonical `manifest_digest` (via `--expected-manifest-digest` on CLI or `expected_manifest_digest=` in Python).

## Canonical Data Digests & `verify_mode`

Every materialized variant records three SHA-256 digests:

| Field | Meaning |
|---|---|
| `file_sha256` | Exact SHA-256 of the Parquet file bytes on disk |
| `row_order_digest` | Order-sensitive SHA-256 over canonical schema JSON + 65,536-row block SHA-256 digests computed by DuckDB (`preserve_insertion_order=true`, independent of Parquet row-group boundaries), normalizing `-0.0`→`+0.0` and all `NaN` bit patterns to `'V:NaN'` |
| `row_multiset_digest` | Order-independent, multiplicity-preserving SHA-256 computed by sorting canonical per-row SHA-256 hashes ascending in DuckDB (out-of-core spill-safe), chunking into 65,536-row blocks, and hashing the block digests with schema |

`verify_mode` controls cached-replay cost without relaxing cryptographic integrity:
- `full` (default): checks `size_bytes`, `file_sha256`, Parquet metadata (`schema`, `row_count`, `row_groups`), physical sort order, `row_order_digest`, `row_multiset_digest`, and boundary stats.
- `sha256`: checks `size_bytes`, `file_sha256`, and Parquet metadata (`schema`, `row_count`, `row_groups`) on cached replay, skipping redundant full-table scans on multi-GB Tier B/C files. Fresh rebuilds from source always run `full`.

For profiles offering both `original` and `ordered` variants, manifest validation and runtime verification both enforce identical schema, `row_count`, and `row_multiset_digest`.

## `.env` / Environment Variable Configuration Contract

Zero-dependency `.env` loader (`src/ltseq_datasets/config.py`). Precedence: **CLI flags > environment variables > `.env` file > built-in defaults**. See [`.env.example`](../.env.example).

| Variable | Meaning |
|---|---|
| `LTSEQ_DATASETS_CACHE_DIR` | Local cache root outside Git |
| `LTSEQ_DATASETS_ENV_FILE` | Optional explicit path to another dotenv file |
| `LTSEQ_DATASETS_SKIP_BUILD` | Boolean (`1`/`0`); globally require local cache/overrides instead of downloading or rebuilding |
| `LTSEQ_DATASETS_SKIP_BUILD_TIERS` | Comma-separated tiers (e.g. `C`) to skip building |
| `LTSEQ_DATASETS_SKIP_BUILD_DATASETS` | Comma-separated dataset IDs to skip building |
| `LTSEQ_DATASETS_LOCAL_FILE_<DATASET_ID>__<PROFILE>__<VARIANT>` | Direct path override for a prebuilt local Parquet file (case-insensitive IDs) |
| `LTSEQ_DATASETS_PREFER_RELEASE` | Prefer GitHub Release assets for `release_asset` profiles (default `1`) |
| `LTSEQ_DATASETS_VERIFY_MODE` | `full` (default) or `sha256` |
| `LTSEQ_DATASETS_OFFLINE` | Boolean (`1`/`0`); forbid all network requests |
| `LTSEQ_DATASETS_MEM_LIMIT` | Optional DuckDB `memory_limit` override (e.g. `8GB`) |

## Cache Layout

```text
<cache_dir>/
  raw/<sha256[:2]>/<sha256>/<filename>
  prepared/<snapshot_id>/<dataset_id>/<manifest_digest[:16]>/<profile>/<variant>/<filename>
  receipts/<snapshot_id>/<dataset_id>/<manifest_digest[:16]>/<profile>.json
```

Cache directories and `.env` must stay outside Git (`.gitignore` ignores `data/`, `cache/`, `.cache/`, `.env`, `*.parquet`, etc., while tracking `.env.example`).

## Exit Codes & Structured Error Contract

| Exit Code | Meaning |
|---|---|
| `0` | Success; all digests, schemas, order checks, and membership checks passed (`suppress_comparison: false`) |
| `2` | Missing, invalid, corrupted, or mismatched data (`status: "missing_data"` or `"error"`, `suppress_comparison: true`, machine-readable `reason_code`) |
| `1` | Unexpected internal error or CLI usage error (`suppress_comparison: true`) |

### `ReasonCode` Values

| `reason_code` | Trigger |
|---|---|
| `MANIFEST_DIGEST_MISMATCH` | Manifest file does not match snapshot index or caller-pinned digest |
| `COMMIT_MISMATCH` | Reserved for caller-side repo commit verification (`#599`) |
| `INVALID_MANIFEST` | Schema violation, missing file, bad SHA-256, non-`public_real` category, `release_asset >= 2 GiB`, duplicate release filename, invalid `.env`/config, or invariant failure |
| `CORRUPTED_CACHE` | Existing cached raw, prepared, or overridden file fails size, SHA-256, metadata, or canonical digest checks (never silently overwritten) |
| `UPSTREAM_BYTES_CHANGED` | Downloaded upstream source or GitHub Release asset differs from pinned `size_bytes` or SHA-256 (temp `.part` file is deleted, never installed) |
| `SOURCE_UNAVAILABLE` | HTTP error (e.g., 404/503), timeout, or connection failure |
| `CACHE_MISSING_OFFLINE` | Required raw/prepared file missing under `offline=True` or `skip_build=True`, or a configured `LTSEQ_DATASETS_LOCAL_FILE_*` path does not exist |
| `OUTPUT_DIGEST_MISMATCH` | Freshly prepared file disagrees with manifest digests |
| `ORDER_VIOLATION` | Physical Parquet order check fails (intra-RG or cross-RG seam) |
| `ROW_MEMBERSHIP_MISMATCH` | `original` and `ordered` differ in schema, `row_count`, or `row_multiset_digest` |
| `SCHEMA_MISMATCH` | Prepared Parquet Arrow schema differs from manifest schema |

No failure mode ever falls back to generated data, latest upstream revisions, or unverified files.

## GitHub Release Assets Export

Use `ltseq-datasets export-release-metadata --snapshot <id> --out <dir>` to produce metadata-only assets (`snapshot.json`, dataset manifests, `release-metadata.json`, `SHA256SUMS.txt`). Add `--include-assets --cache-dir <dir>` to verify and copy every `distribution == "release_asset"` Parquet file (`< 2 GiB` each) into `<dir>` and `SHA256SUMS.txt`, while skipping `rebuild_only` profiles (reported under `skipped_rebuild_only`).
