# Source Evaluation

Issue `Lychee-Technology/ltseq-benchmark-datasets#1` asked to evaluate candidate public dataset sources for provenance, use terms, and anonymous automated download before onboarding.

## Selected Datasets (`v0.1.0`)

| Dataset ID | Publisher / Provenance | Format & Scale | Tier / Distribution | License / Terms | Benchmark Role |
|---|---|---|---|---|---|
| **`nyc_tlc_yellow_2023`** | NYC TLC, `yellow_tripdata_2023-01.parquet` | Parquet, `3.07M` rows (`47.7 MB` raw) | **D** / `release_asset` | NYC Open Data / NYC.gov Terms | Compact tabular trips, tail NULLs (2.34%), long ordered runs |
| **`nyc_tlc_yellow_2025`** | NYC TLC, `yellow_tripdata_2025-{01..12}.parquet` | Parquet, `48.72M` rows (uniform 20-col era #4) | **B** / `release_asset` (`794.4 MB` / `686.8 MB`) | NYC Open Data / NYC.gov Terms | Signal-over-noise algorithm/SIMD & parallel scan proof (`< 2 GiB`/file) |
| **`nyc_tlc_fhvhv_2025_h1`** | NYC TLC, `fhvhv_tripdata_2025-{01..06}.parquet` | Parquet, `121.00M` rows (uniform 25-col era #4) | **D** `small` / **B** `medium` (35M: `1,036.5 MB` / `872.5 MB`) / **C** `large` **`rebuild_only`** (`3.10 GB` / `2.91 GB`) | NYC Open Data / NYC.gov Terms | Wide-table scan (`medium`) + peak RSS, memory scaling & spill stress (`large`, JSON config local cache reuse) |
| **`gh_archive_2024_01`** | GH Archive, `2024-01-15-{12..15}.json.gz` | `gh_archive_ndjson_gz` → 10-col metadata-only Parquet, `1.09M` rows | **D** / `release_asset` (**Option 1A pseudonymized**) | No uniform upstream data license (code MIT / docs CC-BY-4.0); payload-stripped, pseudonymized structural-metadata derivative only | Ordered event stream replacing ClickBench `hits`: sessionization, pattern funnels, ~74.5% NULL `org` fields, skewed bot runs, zero raw PII |
| **`wikimedia_pageviews_2024_01`** | Wikimedia Foundation Analytics, `pageviews-20240115-120000.gz` | `wikimedia_pageviews_gz` → 5-col Parquet, `7.75M` rows | **D** / `release_asset` | **CC0 1.0 Universal** | Compact multilingual UTF-8 string grouping, mixed `DESC`/`ASC` order |
| **`wikimedia_pageviews_2024_01_6h`** | Wikimedia Foundation Analytics, `pageviews-20240115-{12..17}0000.gz` | `wikimedia_pageviews_gz` → 5-col Parquet, `48.93M` rows | **B** / `release_asset` (`425.8 MB` / `352.3 MB`) | **CC0 1.0 Universal** | Signal-over-noise UTF-8 string grouping, Zipfian tail run (28.5M rows at `count_views=1`) |

See [NYC_TLC_2020_2026_SURVEY.md](NYC_TLC_2020_2026_SURVEY.md) for the full 2020–2026 schema-evolution survey across all 327 NYC TLC files.

## Rejected / Removed Sources

| Source | Publisher / Location | License / Terms | Reason Rejected / Removed |
|---|---|---|---|
| **ClickBench `hits`** (`hits.parquet` / `hits_0.parquet`) | ClickHouse / Yandex Metrica | [CC BY-NC-SA 4.0](https://github.com/ClickHouse/ClickBench/blob/main/LICENSE) (**NonCommercial** + ShareAlike) | **Removed from catalog.** The NonCommercial restriction conflicts with commercial use by `Lychee Technology Inc.` and MIT downstream users of `ltseq`. Replaced by `gh_archive_2024_01` + Wikimedia Pageviews |
| **Hugging Face `ananttripathiak/NYC-TAXI-Parquet-Dataframe`** | Unofficial third-party repack (`d1e1dec271b4f93755b02eaeb4fdc9c9d48cb530`) | README contains only `license: mit` frontmatter with no provenance/lineage | **Rejected.** Unofficial repack (+58% larger than official TLC `2023-01` file: 75.4 MB vs 47.7 MB); use authoritative NYC TLC CloudFront URL directly |

## Notes on Other Evaluated Sources

- **Synthetic / Controlled Edge Cases** (including `TPC-H` and `benchmarks/boundary_inputs.py`): Kept outside this catalog (in `Lychee-Technology/ltseq`) and reported separately. This catalog enforces `category: "public_real"`.
- **TPC-H / TPC-DS**: Synthetic OLAP benchmarks. Recommended direction (outside this repo, in `ltseq#603`): use TPC-H via `tpchgen-rs`/DuckDB for joins/semi/anti/agg and label any published results *TPC-H-derived* per TPC Fair Use Policy. TPC-DS is low priority due to schema/query complexity.
- **`db-benchmarks/db-benchmarks`**: **AGPL-3.0** PHP/Docker framework for server-based databases/search engines (Manticore/ES/ClickHouse). Framework code is not reused; only general methodology ideas (CV stopping, cache isolation, frequency pinning) are noted for LTSeq.
