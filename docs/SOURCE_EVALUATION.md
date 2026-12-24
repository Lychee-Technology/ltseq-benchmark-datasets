# Source Evaluation

Issue `Lychee-Technology/ltseq-benchmark-datasets#1` asked to evaluate candidate public dataset sources for provenance, use terms, and anonymous automated download before onboarding.

## Selected Datasets (`v0.1.0`)

| Dataset ID | Publisher / Provenance | Format & Raw Size | License / Terms | Benchmark Role |
|---|---|---|---|---|
| **`nyc_tlc_yellow_2023`** | Authoritative publisher: NYC Taxi and Limousine Commission (TLC), `yellow_tripdata_2023-01.parquet` | Parquet, `47.7 MB` (anonymous HTTPS, HTTP 200) | NYC Open Data (Local Law 11 of 2012) & [NYC.gov Terms of Use](https://www.nyc.gov/home/terms-of-use.page); no registration; TLC disclaimer recorded | Tabular numeric/timestamp trips, tail NULLs (2.34%), long ordered runs. See [NYC_TLC_2020_2026_SURVEY.md](NYC_TLC_2020_2026_SURVEY.md) for 2020–2026 survey |
| **`gh_archive_2024_01`** | GH Archive (public GitHub Events timeline), `2024-01-15-{12..15}.json.gz` | `gh_archive_ndjson_gz` → 10-col metadata-only Parquet, `527.8 MB` raw compressed (4 hrs) | GH Archive code MIT / docs CC-BY-4.0; no NonCommercial restriction; `payload` stripped (no code snippets or commit emails) | Ordered event stream replacing ClickBench `hits`: sessionization, pattern funnels, high-cardinality actor/repo strings, ~78% NULL `org` fields, skewed bot runs |
| **`wikimedia_pageviews_2024_01`** | Wikimedia Foundation Analytics, `pageviews-20240115-120000.gz` | `wikimedia_pageviews_gz` → 5-col Parquet, `65.7 MB` raw compressed (`7.75M` rows) | **CC0 1.0 Universal** (Public Domain dedication — zero NC/SA restrictions) | Ultra-high-cardinality multilingual UTF-8 strings, mixed `DESC`/`ASC` order verification, extreme Zipfian tail runs (4.58M rows at `count_views=1`) |

## Rejected / Removed Sources

| Source | Publisher / Location | License / Terms | Reason Rejected / Removed |
|---|---|---|---|
| **ClickBench `hits`** (`hits.parquet` / `hits_0.parquet`) | ClickHouse / Yandex Metrica | [CC BY-NC-SA 4.0](https://github.com/ClickHouse/ClickBench/blob/main/LICENSE) (**NonCommercial** + ShareAlike) | **Removed from catalog.** The NonCommercial restriction conflicts with commercial use by `Lychee Technology Inc.` and MIT downstream users of `ltseq`. Replaced by `gh_archive_2024_01` + `wikimedia_pageviews_2024_01` |
| **Hugging Face `ananttripathiak/NYC-TAXI-Parquet-Dataframe`** | Unofficial third-party repack (`d1e1dec271b4f93755b02eaeb4fdc9c9d48cb530`) | README contains only `license: mit` frontmatter with no provenance/lineage | **Rejected.** Unofficial repack (+58% larger than official TLC `2023-01` file: 75.4 MB vs 47.7 MB); use authoritative NYC TLC CloudFront URL directly |

## Notes on Other Evaluated Sources

- **Synthetic / Controlled Edge Cases** (including `TPC-H` and `benchmarks/boundary_inputs.py`): Kept outside this catalog (in `Lychee-Technology/ltseq`) and reported separately. This catalog enforces `category: "public_real"`.
- **TPC-H / TPC-DS**: Synthetic OLAP benchmarks. Recommended direction (outside this repo, in `ltseq#603`): use TPC-H via `tpchgen-rs`/DuckDB for joins/semi/anti/agg and label any published results *TPC-H-derived* per TPC Fair Use Policy. TPC-DS is low priority due to schema/query complexity.
- **`db-benchmarks/db-benchmarks`**: **AGPL-3.0** PHP/Docker framework for server-based databases/search engines (Manticore/ES/ClickHouse). Framework code is not reused; only general methodology ideas (CV stopping, cache isolation, frequency pinning) are noted for LTSeq.
