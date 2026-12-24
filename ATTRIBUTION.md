# Data Attribution & Terms

This repository does **not** commit, mirror, or redistribute upstream dataset files. Users fetch files directly from the authoritative publisher into a local cache outside Git.

## `nyc_tlc_yellow_2023` (Included in Snapshot `v0.1.0`)

- **Publisher**: New York City Taxi and Limousine Commission (TLC)
- **Official Data Page**: https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page
- **Source File (Jan 2023)**: `https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2023-01.parquet`
- **Governing Terms**: NYC Open Data (Local Law 11 of 2012) and [NYC.gov Terms of Use](https://www.nyc.gov/home/terms-of-use.page)
- **Attribution**: Data provided by the New York City Taxi and Limousine Commission (TLC), collected by authorized TPEP technology providers.
- **Official Publisher Disclaimer**: *"The trip data was not created by the TLC, and TLC makes no representations as to the accuracy of these data."*
- **Redistribution Policy**: `redistribution_allowed: false` in the manifest — this catalog stores only metadata, digests, and preparation code, not the upstream Parquet file.

## Evaluated Sources Not Onboarded in `v0.1.0`

### Hugging Face `ananttripathiak/NYC-TAXI-Parquet-Dataframe` (Rejected)

- **URL**: https://huggingface.co/datasets/ananttripathiak/NYC-TAXI-Parquet-Dataframe (inspected commit `d1e1dec271b4f93755b02eaeb4fdc9c9d48cb530`)
- **Reason**: Unofficial third-party repack of NYC TLC data with an effectively empty README and an unverified `license: mit` tag. We use the authoritative NYC TLC publisher URL instead.

### ClickBench `hits` (Deferred Pending License Review)

- **Project**: https://github.com/ClickHouse/ClickBench
- **License**: [CC BY-NC-SA 4.0](https://github.com/ClickHouse/ClickBench/blob/main/LICENSE) (Attribution-**NonCommercial**-ShareAlike 4.0 International)
- **Source URLs Evaluated**: `https://datasets.clickhouse.com/hits_compatible/hits.parquet` (14.8 GB) and `https://datasets.clickhouse.com/hits_compatible/athena_partitioned/hits_0.parquet` (122 MB)
- **Status**: Deferred pending maintainer sign-off on the **NonCommercial** clause for internal benchmarking use. See [docs/SOURCE_EVALUATION.md](docs/SOURCE_EVALUATION.md).
