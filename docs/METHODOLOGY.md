# Methodology: Selection, Ordering, Layout & Timing

> **Purpose:** These datasets exist to compare **performance changes across LTSeq versions** on identical, pinned inputs — **not** to compare LTSeq against other database or DataFrame products.

## 1. Deterministic Selection

| Profile | Strategy | Formula | Rows |
|---|---|---|---|
| `small` | `uniform_stride` | `idx[i] = (i * total_rows) // target_rows` for `i in range(100_000)` | `100,000` |
| `medium` | `uniform_stride` | `idx[i] = (i * total_rows) // target_rows` for `i in range(35_000_000)` (`nyc_tlc_fhvhv_2025_h1`, Tier B `release_asset`) | `35,000,000` |
| `large` | `full` | All rows in source order | Full source row count |

### Why `uniform_stride` Instead of First-100k Prefix

In `nyc_tlc_yellow_2023` (`yellow_tripdata_2023-01.parquet`), **all `71,743` NULL rows** in `passenger_count`, `RatecodeID`, `store_and_fwd_flag`, `congestion_surcharge`, and `airport_fee` appear at the end of the file (indices `2,995,023..3,066,765`). A first-100k prefix has `0` NULL rows and covers only early January; `uniform_stride` spans the entire month and preserves the exact proportional NULL rate (`2,339` NULL rows, **2.339%**).

Without anonymization, `prepare.py` pushes the `uniform_stride` filter (when `target_rows < total_rows`) into each source file independently using prefix row-count offsets, avoiding a global full-table sort over all columns just to select the stride subset (reducing `nyc_tlc_fhvhv_2025_h1/small` materialization from `548.7s` to `9.6s`). All variants — including `full` + `source` — flow through `_union_tagged_sql` and a final `ORDER BY` tie-breaker so DuckDB emits standard 2,048-row DataChunks, preserving exact `row_group_size` boundaries and thread-count-independent output bytes.

## 2. Ordering, Tie-Breaking & Null Handling

- **`original`**: source row order (`mode: "source"`).
- **`ordered`**: lexicographically sorted (`mode: "sorted"`) with `nulls_last` on every key (ASC and DESC alike, matching DuckDB's `ORDER BY ... NULLS LAST` semantics).
  - `nyc_tlc_yellow_2023`: `PULocationID ASC, tpep_pickup_datetime ASC, tpep_dropoff_datetime ASC, DOLocationID ASC, VendorID ASC, payment_type ASC, total_amount ASC`
  - `gh_archive_2024_01`: `actor_id ASC, created_at ASC, id ASC` (on Option 1A pseudonymized surrogates; real `created_at` preserved)
  - `wikimedia_pageviews_2024_01` / `wikimedia_pageviews_2024_01_6h`: `count_views DESC, domain_code ASC, page_title ASC, hour_ts ASC`
  - `nyc_tlc_yellow_2025`: `PULocationID ASC, tpep_pickup_datetime ASC, tpep_dropoff_datetime ASC`
  - `nyc_tlc_fhvhv_2025_h1`: `PULocationID ASC, pickup_datetime ASC, dropoff_datetime ASC`

**Tie-breaking**: Internal columns `(__ltseq_ds_source_file_index ASC, __ltseq_ds_source_row_index ASC)` are appended as final tie-breakers and dropped before writing Parquet.

**Float NaN handling**: DuckDB places `NaN` after `+inf` and before `NULL` in `ASC NULLS LAST`, and **first** (before `+inf`) with `NULL` still last in `DESC NULLS LAST`. `verify_parquet_order` mirrors this exact ordering.

## 3. Canonical Physical Layout & Row-Group Sizing

Every dataset is written by **DuckDB `2.0.1`** (`preserve_insertion_order=true`, default `4GB` `memory_limit` capped at 60% of `MemAvailable`/cgroup on smaller hosts, disk spilling to `<cache_dir>/.duckdb_spill`, optional `--mem-limit` override):

- `format`: `parquet`, `PARQUET_VERSION V2` (`version`: `"2.6"`, `data_page_version`: `"2.0"`)
- `compression`: `"zstd"`, `compression_level`: `3`
- `row_group_size`: `16,384` for `small` (7 RGs), `65,536` for Tier D `large`, `131,072` for Tier B `medium`/`large` and Tier C `large`
- Verified deterministic across thread counts (`threads=1/4/8`).

## 4. Original vs Ordered Run-Length & Tier Sizing (`v0.1.0`)

| Dataset | Key | Profile | Tier / Dist | Variant | Rows | RGs | Size (bytes) | Distinct | Run Count | Avg Run Length | Max Run Length | Boundary Density |
|---|---|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| `nyc_tlc_yellow_2023` | `PULocationID` | `small` | D / `release_asset` | `original` | 100,000 | 7 | 1,841,197 | 220 | 96,661 | 1.035 | 5 | 0.9666100 |
| `nyc_tlc_yellow_2023` | `PULocationID` | `small` | D / `release_asset` | `ordered` | 100,000 | 7 | 1,831,864 | 220 | 220 | 454.545 | 5,225 | 0.0022000 |
| `nyc_tlc_yellow_2023` | `PULocationID` | `large` | D / `release_asset` | `original` | 3,066,766 | 47 | 51,088,609 | 257 | 2,860,674 | 1.072 | 18 | 0.9327983 |
| `nyc_tlc_yellow_2023` | `PULocationID` | `large` | D / `release_asset` | `ordered` | 3,066,766 | 47 | 41,164,103 | 257 | 257 | 11,932.942 | 160,030 | 0.0000838 |
| `gh_archive_2024_01` | `actor_id` | `small` | D / `release_asset` | `original` | 100,000 | 7 | 2,481,784 | 41,430 | 96,493 | 1.036 | 8 | 0.9649300 |
| `gh_archive_2024_01` | `actor_id` | `small` | D / `release_asset` | `ordered` | 100,000 | 7 | 2,349,041 | 41,430 | 41,430 | 2.414 | 12,065 | 0.4143000 |
| `gh_archive_2024_01` | `actor_id` | `large` | D / `release_asset` | `original` | 1,093,939 | 17 | 21,613,778 | 192,107 | 1,042,794 | 1.049 | 33 | 0.9532469 |
| `gh_archive_2024_01` | `actor_id` | `large` | D / `release_asset` | `ordered` | 1,093,939 | 17 | 16,667,261 | 192,107 | 192,107 | 5.694 | 132,721 | 0.1756103 |
| `wikimedia_pageviews_2024_01` | `count_views` | `small` | D / `release_asset` | `original` | 100,000 | 7 | 1,235,107 | 217 | 60,167 | 1.662 | 40 | 0.6016700 |
| `wikimedia_pageviews_2024_01` | `count_views` | `small` | D / `release_asset` | `ordered` | 100,000 | 7 | 1,322,053 | 217 | 217 | 460.829 | 59,029 | 0.0021700 |
| `wikimedia_pageviews_2024_01` | `count_views` | `large` | D / `release_asset` | `original` | 7,753,171 | 119 | 68,370,815 | 1,227 | 4,602,882 | 1.684 | 405 | 0.5936773 |
| `wikimedia_pageviews_2024_01` | `count_views` | `large` | D / `release_asset` | `ordered` | 7,753,171 | 119 | 72,735,646 | 1,227 | 1,227 | 6,318.803 | 4,579,080 | 0.0001583 |
| `nyc_tlc_yellow_2025` | `PULocationID` | `small` | D / `release_asset` | `original` | 100,000 | 7 | 2,252,893 | 243 | 97,049 | 1.030 | 4 | 0.9704900 |
| `nyc_tlc_yellow_2025` | `PULocationID` | `small` | D / `release_asset` | `ordered` | 100,000 | 7 | 2,435,559 | 243 | 243 | 411.523 | 4,380 | 0.0024300 |
| `nyc_tlc_yellow_2025` | `PULocationID` | `large` | B / `release_asset` | `original` | 48,722,602 | 372 | 794,417,332 | 262 | 45,459,790 | 1.072 | 25 | 0.9330329 |
| `nyc_tlc_yellow_2025` | `PULocationID` | `large` | B / `release_asset` | `ordered` | 48,722,602 | 372 | 686,814,236 | 262 | 262 | 185,964.130 | 2,125,560 | 0.0000054 |
| `wikimedia_pageviews_2024_01_6h` | `count_views` | `small` | D / `release_asset` | `original` | 100,000 | 7 | 1,402,918 | 221 | 61,350 | 1.630 | 46 | 0.6135000 |
| `wikimedia_pageviews_2024_01_6h` | `count_views` | `small` | D / `release_asset` | `ordered` | 100,000 | 7 | 1,323,221 | 221 | 221 | 452.489 | 58,182 | 0.0022100 |
| `wikimedia_pageviews_2024_01_6h` | `count_views` | `large` | B / `release_asset` | `original` | 48,928,827 | 374 | 425,801,653 | 2,742 | 29,500,224 | 1.659 | 486 | 0.6029211 |
| `wikimedia_pageviews_2024_01_6h` | `count_views` | `large` | B / `release_asset` | `ordered` | 48,928,827 | 374 | 352,317,091 | 2,742 | 2,742 | 17,844.211 | 28,473,353 | 0.0000560 |
| `nyc_tlc_fhvhv_2025_h1` | `PULocationID` | `small` | D / `release_asset` | `original` | 100,000 | 7 | 4,190,667 | 257 | 99,272 | 1.007 | 3 | 0.9927200 |
| `nyc_tlc_fhvhv_2025_h1` | `PULocationID` | `small` | D / `release_asset` | `ordered` | 100,000 | 7 | 4,451,551 | 257 | 257 | 389.105 | 1,941 | 0.0025700 |
| `nyc_tlc_fhvhv_2025_h1` | `PULocationID` | `medium` | B / `release_asset` | `original` | 35,000,000 | 268 | 1,036,534,829 | 263 | 34,699,921 | 1.009 | 7 | 0.9914263 |
| `nyc_tlc_fhvhv_2025_h1` | `PULocationID` | `medium` | B / `release_asset` | `ordered` | 35,000,000 | 268 | 872,497,066 | 263 | 263 | 133,079.848 | 697,319 | 0.0000075 |
| `nyc_tlc_fhvhv_2025_h1` | `PULocationID` | `large` | C / `rebuild_only` | `original` | 120,995,191 | 924 | 3,099,890,232 | 263 | 114,639,509 | 1.055 | 16 | 0.9474716 |
| `nyc_tlc_fhvhv_2025_h1` | `PULocationID` | `large` | C / `rebuild_only` | `ordered` | 120,995,191 | 924 | 2,913,995,535 | 263 | 263 | 460,057.760 | 2,410,253 | 0.0000022 |

All 24 `release_asset` files total **`4,467,140,274` bytes (`4.16 GiB`)**, with largest single file **`988.5 MiB`** (comfortably below GitHub Releases' `2 GiB` per-asset limit).

## 5. Separate Timing Measurement

Preparation, download, and verification timings are always recorded separately from benchmark execution under `timing_seconds`:

- `fetch` — anonymous HTTPS raw upstream download (`0.0` on cache hit or Release asset fetch)
- `fetch_release` — GitHub Release asset download (`0.0` on cache hit or rebuild from source)
- `verify_raw` — SHA-256 verification of cached raw source(s)
- `prepare_original` / `prepare_ordered` — parse/select/pseudonymize/sort/write for each variant
- `verify_prepared` — cached/downloaded/built file verification (`full` or `sha256` on replay)
- `total_preparation` — wall-clock total for the invocation
