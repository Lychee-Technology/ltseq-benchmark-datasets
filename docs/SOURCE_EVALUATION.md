# Source Evaluation

Issue `Lychee-Technology/ltseq-benchmark-datasets#1` asked to evaluate three candidate public dataset sources for provenance, use terms, and anonymous automated download before onboarding.

## Comparison Summary

| Source | Publisher / Provenance | Access & Size | License / Terms | Decision |
|---|---|---|---|---|
| **NYC TLC Yellow Taxi (`yellow_tripdata_2023-01.parquet`)** | Authoritative publisher: NYC Taxi and Limousine Commission (TLC) via official CloudFront distribution linked from `nyc.gov` | Anonymous HTTPS, `47,673,370` bytes (~45.5 MiB), HTTP 200, `accept-ranges: bytes`, `Last-Modified: Mon, 20 Mar 2023 20:46:51 GMT` | NYC Open Data (Local Law 11 of 2012) & [NYC.gov Terms of Use](https://www.nyc.gov/home/terms-of-use.page); no registration; TLC disclaimer recorded | **Selected** for `v0.1.0` |
| **Hugging Face `ananttripathiak/NYC-TAXI-Parquet-Dataframe`** | Unofficial third-party repack (commit `d1e1dec271b4f93755b02eaeb4fdc9c9d48cb530`) | Anonymous HTTPS, `2023-1.parquet` is `75,427,034` bytes (+58% larger than official TLC file!) | README contains only `license: mit` frontmatter with no attribution, provenance, or data lineage | **Rejected** — use official TLC publisher directly |
| **ClickBench `hits`** (`hits.parquet` / `athena_partitioned/hits_0.parquet`) | ClickHouse / Yandex Metrica anonymized web analytics traffic | Anonymous HTTPS, monolithic `hits.parquet` is `14,779,976,446` bytes (~13.8 GiB); `hits_0.parquet` is `122,446,530` bytes (~116.8 MiB) | [CC BY-NC-SA 4.0](https://github.com/ClickHouse/ClickBench/blob/main/LICENSE) (**NonCommercial** + ShareAlike) | **Deferred** pending maintainer sign-off on NonCommercial terms |

## Key Findings

1. **NYC TLC Official vs Hugging Face Mirror**:
   - The official `yellow_tripdata_2023-01.parquet` file is directly linked on `https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page`, downloads anonymously in `<1s` from CloudFront, and has an exact verifiable SHA-256 (`32df6f67578fa86c484a6b5ef23a5281992ff085521082340b0f9e5889e9a572`).
   - The Hugging Face mirror's `trip_records/2023-1.parquet` is 75.4 MB vs 47.7 MB (58% larger), has an empty README, and applies a blanket `license: mit` tag without legal basis to upstream NYC TLC data. Using the authoritative publisher eliminates unnecessary repack risk and saves bandwidth.
   - Note on NULL placement: all `71,743` rows with NULL values in `passenger_count`, `RatecodeID`, `store_and_fwd_flag`, `congestion_surcharge`, and `airport_fee` occur at the very end of the file (row indices `2,995,023..3,066,765`). See [METHODOLOGY.md](METHODOLOGY.md) for why we chose `uniform_stride` sampling for the `small` profile.

2. **ClickBench `hits` (Ordered Event Stream Candidate)**:
   - ClickBench remains valuable for ordered event-stream benchmarking and historical continuity with `LTSeq`'s existing `benchmarks/prepare_data.py` / `benchmarks/bench_vs.py`.
   - However, ClickBench's repository license is **CC BY-NC-SA 4.0**, which includes a **NonCommercial** restriction. Because `ltseq-benchmark-datasets` is owned by a commercial organization (`Lychee-Technology`), onboarding ClickBench into this catalog requires an explicit maintainer legal/policy decision.
   - Until then, existing local ClickBench scripts inside `Lychee-Technology/ltseq` remain available for internal historical continuity, reported separately.
   - If approved in a future snapshot (`v0.2.0`), prefer the partitioned `hits_0.parquet` (`122 MB`) for automated CI/runner tests alongside the full monolithic source.

3. **Synthetic / Generated Cases**:
   - Controlled edge-case datasets (such as `benchmarks/boundary_inputs.py` for `#597`) remain in `Lychee-Technology/ltseq` and are explicitly disallowed from this catalog (`category` must be `"public_real"`).
