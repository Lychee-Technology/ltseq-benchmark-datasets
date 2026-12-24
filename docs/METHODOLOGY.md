# Methodology: Selection, Ordering, Layout & Timing

> **Purpose:** These datasets exist to compare **performance changes across LTSeq versions** on identical, pinned inputs — **not** to compare LTSeq against other database or DataFrame products.

## 1. Deterministic Selection

| Profile | Strategy | Formula | Rows |
|---|---|---|---|
| `small` | `uniform_stride` | `idx[i] = (i * total_rows) // target_rows` for `i in range(100_000)` | `100,000` |
| `large` | `full` | All rows in source order | Full source row count |

### Why `uniform_stride` Instead of First-100k Prefix

In `nyc_tlc_yellow_2023` (`yellow_tripdata_2023-01.parquet`), **all `71,743` NULL rows** in `passenger_count`, `RatecodeID`, `store_and_fwd_flag`, `congestion_surcharge`, and `airport_fee` appear at the end of the file (indices `2,995,023..3,066,765`). A first-100k prefix has `0` NULL rows and covers only early January; `uniform_stride` spans the entire month and preserves the exact proportional NULL rate (`2,339` NULL rows, **2.339%**).

On `gh_archive_2024_01` (4 consecutive hourly files) and `wikimedia_pageviews_2024_01` (domain-ordered dump), `uniform_stride` similarly avoids skewing the `small` slice to a single hour or a single Wikimedia project prefix.

## 2. Ordering, Tie-Breaking & Null Handling

- **`original`**: source row order (`mode: "source"`).
- **`ordered`**: lexicographically sorted (`mode: "sorted"`) with `nulls_last` on every key (ASC and DESC alike, matching DuckDB's `ORDER BY ... NULLS LAST` semantics).
  - `nyc_tlc_yellow_2023`: `PULocationID ASC, tpep_pickup_datetime ASC, tpep_dropoff_datetime ASC, DOLocationID ASC, VendorID ASC, payment_type ASC, total_amount ASC`
  - `gh_archive_2024_01`: `actor_id ASC, created_at ASC, id ASC`
  - `wikimedia_pageviews_2024_01`: `count_views DESC, domain_code ASC, page_title ASC, hour_ts ASC`

**Tie-breaking**: Before sorting, internal columns `(__ltseq_ds_source_file_index ASC, __ltseq_ds_source_row_index ASC)` are appended as final tie-breakers and dropped before writing Parquet so the output schema stays exact.

**Float NaN handling**: DuckDB places `NaN` after `+inf` and before `NULL` in `ASC NULLS LAST`, and **first** (before `+inf`) with `NULL` still last in `DESC NULLS LAST`. `verify_parquet_order` mirrors this exact ordering.

## 3. Canonical Physical Layout & Format Recommendation

Every supported upstream format (`parquet`, `gh_archive_ndjson_gz`, `wikimedia_pageviews_gz`) is converted during `prepare` / `materialize` by **DuckDB `2.0.1`** (with `preserve_insertion_order=true`, automatic out-of-core disk spilling to `<cache_dir>/.duckdb_spill`, and optional `--mem-limit`):

- `format`: `parquet`, `PARQUET_VERSION V2` (`version`: `"2.6"`, `data_page_version`: `"2.0"`)
- `compression`: `"zstd"`, `compression_level`: `3`
- `row_group_size`: `16,384` for `small` (7 RGs), `65,536` for `large`
- Verified deterministic across thread counts (`threads=1/4/8`).

### Format Comparison

| Format | Fit for LTSeq Cross-Version Benchmarks | Trade-offs | Recommendation |
|---|---|---|---|
| **Parquet v2 (`2.6`, `data_page_version="2.0"`) + ZSTD (level 3)** | Exercises LTSeq's native Rust `parquet 60.2` / `datafusion 56` reader and direct row-group fast paths (`group_ordered`, `search_pattern_count`) | Good balance of compact cache size, fast decode, deterministic bytes, and realistic columnar I/O | **Default (already used across all `v0.1.0` datasets)** |
| **Parquet v2 + LZ4 / Snappy / Uncompressed** | Same Parquet code paths with lower CPU spent on decompression | Larger disk footprint and cache I/O | Optional future profile when isolating pure compute kernels from decompression |
| **Arrow IPC / Feather v2** | Zero-copy/mmap load for in-memory tests | Bypasses LTSeq's direct Parquet row-group fast paths, page decoding, and statistics pruning | Not recommended as primary catalog format (keep for targeted in-memory microbenchmarks inside LTSeq) |

## 4. Original vs Ordered Run-Length & Sampling Effects (for `#602`)

| Dataset | Key | Profile | Variant | Rows | RGs | Size (bytes) | Distinct | Run Count | Avg Run Length | Max Run Length | Boundary Density |
|---|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| `nyc_tlc_yellow_2023` | `PULocationID` | `small` | `original` | 100,000 | 7 | 1,841,197 | 220 | 96,661 | 1.035 | 5 | 0.96661 |
| `nyc_tlc_yellow_2023` | `PULocationID` | `small` | `ordered` | 100,000 | 7 | 1,831,864 | 220 | 220 | 454.545 | 5,225 | 0.00220 |
| `nyc_tlc_yellow_2023` | `PULocationID` | `large` | `original` | 3,066,766 | 47 | 51,088,609 | 257 | 2,860,674 | 1.072 | 18 | 0.93280 |
| `nyc_tlc_yellow_2023` | `PULocationID` | `large` | `ordered` | 3,066,766 | 47 | 41,164,103 | 257 | 257 | 11,932.942 | 160,030 | 0.0000838 |
| `gh_archive_2024_01` | `actor_id` | `small` | `original` | 100,000 | 7 | 2,970,780 | 41,430 | 96,493 | 1.036 | 8 | 0.96493 |
| `gh_archive_2024_01` | `actor_id` | `small` | `ordered` | 100,000 | 7 | 2,453,624 | 41,430 | 41,430 | 2.414 | 12,065 | 0.41430 |
| `gh_archive_2024_01` | `actor_id` | `large` | `original` | 1,093,939 | 17 | 26,575,443 | 192,107 | 1,042,794 | 1.049 | 33 | 0.95325 |
| `gh_archive_2024_01` | `actor_id` | `large` | `ordered` | 1,093,939 | 17 | 17,141,746 | 192,107 | 192,107 | 5.694 | 132,721 | 0.17561 |
| `wikimedia_pageviews_2024_01` | `count_views` | `small` | `original` | 100,000 | 7 | 1,235,107 | 217 | 60,167 | 1.662 | 40 | 0.60167 |
| `wikimedia_pageviews_2024_01` | `count_views` | `small` | `ordered` | 100,000 | 7 | 1,322,053 | 217 | 217 | 460.829 | 59,029 | 0.00217 |
| `wikimedia_pageviews_2024_01` | `count_views` | `large` | `original` | 7,753,171 | 119 | 68,370,815 | 1,227 | 4,602,882 | 1.684 | 405 | 0.59368 |
| `wikimedia_pageviews_2024_01` | `count_views` | `large` | `ordered` | 7,753,171 | 119 | 72,735,646 | 1,227 | 1,227 | 6,318.803 | 4,579,080 | 0.0001583 |

### How Sampling Affects `#602` Runs

- **`nyc_tlc_yellow_2023`** (`ordered`): uniform-stride sampling reduces average run length ~26x (`11,933` → `455`) and drops 37 rare zones (`257` → `220`).
- **`gh_archive_2024_01`** (`ordered`): naturally high cardinality and skewed — even in `large`, average run length is `5.69` (density `0.176`) while bot actors reach `132,721` consecutive rows.
- **`wikimedia_pageviews_2024_01`** (`ordered`): extreme Zipfian skew — a single run (`count_views == 1`) spans `4,579,080` rows (~59% of the entire table), crossing dozens of row groups in `large` (119 RGs).

## 5. Separate Timing Measurement

Preparation and verification timings are always recorded separately from benchmark execution under `timing_seconds` in the JSON output and cached receipt:

- `fetch` — anonymous HTTPS download (`0.0` on cache hit or offline replay)
- `verify_raw` — SHA-256 verification of cached raw source(s)
- `prepare_original` / `prepare_ordered` — parse/select/sort/write for each variant
- `verify_prepared` — file SHA-256, schema, row/RG count, physical sort order, `row_order_digest`, `row_multiset_digest`, and boundary stats verification (recorded on both initial build and offline replay)
- `total_preparation` — wall-clock total for the invocation
