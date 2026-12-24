# Manifest v1 Contract & Integration Interface

This document specifies the interface between `ltseq-benchmark-datasets` and consumers such as `Lychee-Technology/ltseq#599` for **cross-version LTSeq performance comparison** (not cross-product comparison).

All supported upstream source formats (`parquet`, `gh_archive_ndjson_gz`, `wikimedia_pageviews_gz`) are parsed, converted, verified, and hashed by **DuckDB `2.0.1`** (sole runtime dependency, with out-of-core disk spilling and optional `--mem-limit`) into canonical **Parquet v2 (`PARQUET_VERSION V2`, `version="2.6"`) with ZSTD (`compression_level=3`)** and pinned row-group sizes. `tool_versions` pins `catalog_package`, `python`, and `duckdb`.

## Schema & Immutability

- JSON Schema: [`manifests/schema/manifest.v1.schema.json`](../manifests/schema/manifest.v1.schema.json).
- Snapshots live under `manifests/snapshots/<snapshot_id>/` (e.g., `v0.1.0`), each containing:
  - `snapshot.json`: lists every dataset manifest in the snapshot and pins its canonical `manifest_digest`.
  - `<dataset_id>.json`: complete dataset manifest (`manifest_version: 1`, `category: "public_real"`, provenance, pinned upstream sources, exact Arrow schema, canonical physical layout, profiles, variants, boundary stats, and tool versions).
- Supported upstream `sources[].format` values: `parquet`, `gh_archive_ndjson_gz` (projects 10 metadata-only columns, stripping `payload`), and `wikimedia_pageviews_gz` (5-column UTF-8; requires ISO-8601 UTC `source_timestamp`).
- Released snapshots are **immutable**. Any change to upstream source bytes, selection, ordering, layout, or schema requires a new snapshot directory.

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

## Canonical Data Digests

Every materialized variant records three SHA-256 digests:

| Field | Meaning |
|---|---|
| `file_sha256` | Exact SHA-256 of the Parquet file bytes on disk |
| `row_order_digest` | Order-sensitive SHA-256 over canonical schema JSON + 65,536-row block SHA-256 digests computed by DuckDB (`preserve_insertion_order=true`, independent of Parquet row-group boundaries), normalizing `-0.0`→`+0.0` and all `NaN` bit patterns to `'V:NaN'` |
| `row_multiset_digest` | Order-independent, multiplicity-preserving SHA-256 computed by sorting canonical per-row SHA-256 hashes ascending in DuckDB (out-of-core spill-safe), chunking into 65,536-row blocks, and hashing the block digests with schema |

For profiles offering both `original` and `ordered` variants, manifest validation and runtime verification both enforce:
- identical Arrow schema,
- identical `row_count`,
- identical `row_multiset_digest`.

## Cache Layout

```text
<cache_dir>/
  raw/<sha256[:2]>/<sha256>/<filename>
  prepared/<snapshot_id>/<dataset_id>/<manifest_digest[:16]>/<profile>/<variant>/<filename>
  receipts/<snapshot_id>/<dataset_id>/<manifest_digest[:16]>/<profile>.json
```

Cache directories must stay outside Git (`.gitignore` ignores `data/`, `cache/`, `.cache/`, `*.parquet`, etc.).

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
| `INVALID_MANIFEST` | Schema violation, missing file, bad SHA-256, non-`public_real` category, or invariant failure |
| `CORRUPTED_CACHE` | Existing cached raw or prepared file fails size, SHA-256, metadata, or canonical digest checks (never silently overwritten) |
| `UPSTREAM_BYTES_CHANGED` | Newly downloaded bytes differ from pinned `size_bytes` or `sha256` (temp `.part` file is deleted, never installed) |
| `SOURCE_UNAVAILABLE` | HTTP error (e.g., 404/503), timeout, or connection failure |
| `CACHE_MISSING_OFFLINE` | Required raw or prepared file missing when `offline=True` (never substitutes generated data) |
| `OUTPUT_DIGEST_MISMATCH` | Freshly prepared file disagrees with manifest digests |
| `ORDER_VIOLATION` | Physical Parquet order check fails (intra-RG or cross-RG seam) |
| `ROW_MEMBERSHIP_MISMATCH` | `original` and `ordered` differ in schema, `row_count`, or `row_multiset_digest` |
| `SCHEMA_MISMATCH` | Prepared Parquet Arrow schema differs from manifest schema |

No failure mode ever falls back to generated data, latest upstream revisions, or unverified files.

## Metadata-Only GitHub Release Assets

GitHub Releases publish **metadata only** (never `.parquet` or raw upstream files). Use `ltseq-datasets export-release-metadata --snapshot <id> --out <dir>` to produce:

- `snapshot.json` and each dataset manifest `<dataset_id>.json`,
- `release-metadata.json` (with `release_policy: "metadata_only"`, `contains_data_files: false`, `sources[].url`, `tool_versions`, and expected Parquet `file_sha256` / `row_order_digest` / `row_multiset_digest`),
- `SHA256SUMS.txt` covering all exported metadata files.
