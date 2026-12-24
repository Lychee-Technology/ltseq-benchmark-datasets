# Methodology: Selection, Ordering, Layout & Timing

## 1. Deterministic Selection

| Profile | Strategy | Formula | Rows |
|---|---|---|---|
| `small` | `uniform_stride` | `idx[i] = (i * total_rows) // target_rows` for `i in range(100_000)` | `100,000` |
| `large` | `full` | All rows in source order | `3,066,766` |

### Why `uniform_stride` Instead of First-100k Prefix

In `yellow_tripdata_2023-01.parquet`, **all `71,743` NULL rows** in `passenger_count`, `RatecodeID`, `store_and_fwd_flag`, `congestion_surcharge`, and `airport_fee` appear at the very end of the file (indices `2,995,023..3,066,765`). A naive first-100k prefix contains `0` NULL rows and covers only early January.

`uniform_stride` spans the entire month (`2022-12-31 23:59:40` to `2023-02-01 00:56:53`) and preserves the exact proportional NULL rate: **`2,339` NULL rows (2.339%)** vs `71,743 / 3,066,766` (**2.339%**).

## 2. Ordering, Tie-Breaking & Null Handling

Both variants preserve the exact upstream 19-column NYC TLC schema (no renamed columns, no leaked helper columns):

- **`original`**: source row order (`mode: "source"`).
- **`ordered`**: lexicographically sorted (`mode: "sorted"`) by:
  1. `PULocationID ASC`
  2. `tpep_pickup_datetime ASC`
  3. `tpep_dropoff_datetime ASC`
  4. `DOLocationID ASC`
  5. `VendorID ASC`
  6. `payment_type ASC`
  7. `total_amount ASC`

**Tie-breaking**: Before sorting, internal columns `(__ltseq_ds_source_file_index ASC, __ltseq_ds_source_row_index ASC)` are appended as final tie-breakers and dropped before writing Parquet. Equal sort keys always preserve exact source order.

**Null handling**: `nulls_last` on every sort key (ASC and DESC alike), matching PyArrow 27's per-key 3-tuple `(col, direction, "at_end")` semantics and DuckDB's default `NULLS LAST`. For floats, PyArrow places `NaN` after all non-NaN numbers and before `NULL` for both ASC and DESC; `verify_parquet_order` mirrors this exact ordering.

## 3. Canonical Physical Layout

Written with PyArrow `27.0.0`:

- `format`: `parquet`
- `version`: `"2.6"`
- `data_page_version`: `"2.0"`
- `compression`: `"zstd"`, `compression_level`: `3`
- `use_dictionary`: `true`
- `write_statistics`: `true`
- `store_schema`: `true`
- `row_group_size`: `16,384` for `small` (7 row groups), `65,536` for `large` (47 row groups)

Identical inputs produce byte-identical `file_sha256` across runs in the same PyArrow version.

## 4. Original vs Ordered Run-Length & Sampling Effects (for `#602`)

Measured on `PULocationID` (`0` NULLs in this key column; NULL-heavy payload columns are documented above):

| Profile | Variant | Rows | Row Groups | Size (bytes) | Distinct `PULocationID` | Run Count | Avg Run Length | Max Run Length | Boundary Density (`runs / rows`) |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| `small` | `original` | 100,000 | 7 | 2,088,205 | 220 | 96,661 | 1.035 | 5 | 0.96661 |
| `small` | `ordered` | 100,000 | 7 | 2,123,799 | 220 | 220 | 454.545 | 5,225 | 0.00220 |
| `large` | `original` | 3,066,766 | 47 | 50,239,072 | 257 | 2,860,674 | 1.072 | 18 | 0.93280 |
| `large` | `ordered` | 3,066,766 | 47 | 57,318,433 | 257 | 257 | 11,932.942 | 160,030 | 0.0000838 |

### How Sampling Affects `#602` Runs

- In **`original`**, both `small` and `large` have very high boundary density (`0.967` vs `0.933`) and average run length `~1.05`, stressing per-row boundary emission.
- In **`ordered`**, `uniform_stride` sampling keeps **220 / 257** distinct `PULocationID` values (dropping 37 rare zones) and reduces average run length by ~26x (`11,933` → `455`) and boundary density increases by ~26x (`0.000084` → `0.0022`).
- Consequently, `small` is suitable for correctness, smoke tests, and high-frequency development checks, while `large` is required to capture long-run throughput, multi-row-group seams (47 RGs), and tail/rare-zone behavior.

**Note on `row_multiset_digest`**:
- `small` (`original` == `ordered`): `e0f9f56fe21eb4d4606b43110f7e0bde7a79b6414f1b6675f6ff65a2e92e6cab`
- `large` (`original` == `ordered`): `b7e8364caf92a5f4e45ab7e001631aa4609ef0c4639bb8b1dd1bd89a31157a6f`

## 5. Separate Timing Measurement

Preparation and verification timings are always recorded separately from benchmark execution under `timing_seconds` in the JSON output and cached receipt:

- `fetch` — anonymous HTTPS download (`0.0` on cache hit or offline replay)
- `verify_raw` — SHA-256 verification of cached raw source
- `prepare_original` — selection + Parquet write for `original`
- `prepare_ordered` — selection + multi-key sort + Parquet write for `ordered`
- `verify_prepared` — file SHA-256, schema, row/RG count, physical sort order, `row_order_digest`, `row_multiset_digest`, and boundary stats verification (recorded on both initial build and offline replay)
- `total_preparation` — wall-clock total for the invocation
