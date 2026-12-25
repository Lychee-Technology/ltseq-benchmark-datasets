# NYC TLC Trip Record Data Survey (2020–2026)

Empirical survey of all publicly listed NYC TLC monthly Parquet files from **2020-01 through 2026-10** on `https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page` (retrieved **2026-12-24** via HTTP `HEAD` and Parquet footer `Range` reads — no full multi-GB download required).

## Totals Across All 4 Trip Types

| Trip Type | Files | Total Size | Total Rows | Distinct Schemas |
|---|---:|---:|---:|---:|
| `yellow` | 82 (`2020-01`..`2026-10`) | 4.28 GB | 261,357,539 | 5 |
| `green` | 82 (`2020-01`..`2026-10`) | 0.13 GB | 6,115,320 | 4 |
| `fhv` | 81 (`2020-01`..`2026-09`) | 1.32 GB | 122,336,355 | 3 |
| `fhvhv` | 82 (`2020-01`..`2026-10`) | 36.41 GB | 1,457,758,720 | 4 |
| **Total** | **327** | **42.14 GB** | **1,847,567,934** | — |

All files are anonymously downloadable over HTTPS from `https://d37ci6vzurychx.cloudfront.net/trip-data/<type>_tripdata_<YYYY>-<MM>.parquet` with HTTP `accept-ranges: bytes`.

## Year-by-Year Breakdown

### Yellow Taxi (`yellow`)

| Year | Files | Size (GB) | Rows |
|---|---:|---:|---:|
| 2020 | 12 | 0.37 | 24,649,092 |
| 2021 | 12 | 0.48 | 30,904,308 |
| 2022 | 12 | 0.62 | 39,656,098 |
| 2023 | 12 | 0.64 | 38,310,226 |
| 2024 | 12 | 0.69 | 41,169,720 |
| 2025 | 12 | 0.83 | 48,722,602 |
| 2026 | 10 (`01`..`10`) | 0.65 | 37,945,493 |

### Green Taxi (`green`)

| Year | Files | Size (GB) | Rows |
|---|---:|---:|---:|
| 2020 | 12 | 0.03 | 1,734,176 |
| 2021 | 12 | 0.02 | 1,068,755 |
| 2022 | 12 | 0.02 | 840,402 |
| 2023 | 12 | 0.02 | 787,060 |
| 2024 | 12 | 0.02 | 660,218 |
| 2025 | 12 | 0.01 | 591,375 |
| 2026 | 10 (`01`..`10`) | 0.01 | 433,334 |

### For-Hire Vehicle (`fhv`)

| Year | Files | Size (GB) | Rows |
|---|---:|---:|---:|
| 2020 | 12 | 0.15 | 14,945,465 |
| 2021 | 12 | 0.15 | 14,805,265 |
| 2022 | 12 | 0.15 | 14,511,664 |
| 2023 | 12 | 0.18 | 15,858,639 |
| 2024 | 12 | 0.20 | 17,630,326 |
| 2025 | 12 | 0.27 | 25,047,544 |
| 2026 | 9 (`01`..`09`) | 0.21 | 19,537,452 |

### High-Volume FHV (`fhvhv` — Uber/Lyft/etc.)

| Year | Files | Size (GB) | Rows |
|---|---:|---:|---:|
| 2020 | 12 | 3.73 | 143,309,871 |
| 2021 | 12 | 4.55 | 174,596,652 |
| 2022 | 12 | 5.44 | 212,416,083 |
| 2023 | 12 | 5.82 | 232,490,020 |
| 2024 | 12 | 5.78 | 239,470,448 |
| 2025 | 12 | 5.96 | 243,589,684 |
| 2026 | 10 (`01`..`10`) | 5.14 | 211,885,962 |

## Schema Evolution & Breaking Transitions

Naively concatenating NYC TLC Parquet files across years **fails** because of schema, column-name casing, Arrow-type, and row-group-layout breaks:

### Yellow Taxi Schema Eras (5 Distinct Schemas)

| Era | Months | Cols | Key Changes vs Previous Era |
|---|---|---:|---|
| #1 | `2020-01`..`2020-07`, `2020-10` (8m) | 19 | `airport_fee: null` (Arrow null type), single row group per file |
| #2 | `2020-08`, `2020-09`, `2020-11`..`2023-01` (29m) | 19 | `airport_fee` changes `null` → `double` *(this is the era used by `v0.1.0` `nyc_tlc_yellow_2023`)* |
| #3 | `2023-02`..`2024-12` (23m) | 19 | **Major break**: `airport_fee` renamed to **`Airport_fee`**; `VendorID`/`PULocationID`/`DOLocationID` `int64` → **`int32`**; `passenger_count`/`RatecodeID` `double` → **`int64`**; `store_and_fwd_flag` `string` → **`large_string`**; row groups split from 1 RG → 3–4 RGs (~1M rows/RG) |
| #4 | `2025-01`..`2026-05` (17m) | 20 | Added `cbd_congestion_fee: double` (NYC congestion pricing) |
| #5 | `2026-06`..`2026-10` (5m) | 21 | Added `request_source: large_string` |

### Other Trip Types (Summary of Breaks)

- **`green`** (4 eras): `2020-01`..`2023-01` (20 cols) → `2023-02`..`2024-12` (20 cols; `int32`/`int64`/`large_string` break + `ehail_fee: null`→`double`) → `2025-01`..`2026-05` (21 cols; `+cbd_congestion_fee`) → `2026-06`..`2026-10` (22 cols; `+request_source`).
- **`fhv`** (3 eras): `2020-01`..`2023-01` (7 cols, with `2020-07` distinct schema variant) → `2023-02`..`2026-09` (7 cols; `dispatching_base_num`/`Affiliated_base_number` `string`→`large_string`, `PUlocationID`/`DOlocationID` `double`→`int64`, `SR_Flag` `null`→`int64`, 1 RG → 2 RGs).
- **`fhvhv`** (4 eras): `2020-01`..`2023-01` (24 cols, with `2020-04`/`2020-10` distinct variant) → `2023-02`..`2024-12` (24 cols; `PULocationID`/`DOLocationID` `int64`→`int32`, all 8 string cols `string`→`large_string`, 1 RG → ~19–20 RGs) → `2025-01`..`2026-10` (25 cols; `+cbd_congestion_fee`).

## Recommendations for Future Scaling Profiles

1. **Keep `v0.1.0` `nyc_tlc_yellow_2023` immutable**: `2023-01` (`3.07M` rows, 47.7 MB) is clean and already pinned in `v0.1.0`.
2. **Pin future multi-month scaling profiles inside a single uniform schema era**:
   - **Medium/Large (~49M rows, 0.83 GB)**: Full-year **2025 Yellow** (`2025-01`..`2025-12`, uniform 20-column schema, no `2023-02` or `2026-06` breaks).
   - **XL / Out-of-core (~244M rows, 5.96 GB)**: Full-year **2025 FHVHV** (`2025-01`..`2025-12`, uniform 25-column schema, rich string license/base columns + multiple timestamps).
   - **Do not** concatenate across `2023-02`, `2025-01`, or `2026-06` without explicit, versioned schema-normalization rules in a new manifest version.
