# Data Attribution & Terms

This repository does **not** commit, mirror, or redistribute upstream dataset files. Users fetch files directly from the authoritative publisher into a local cache outside Git.

## Onboarded Datasets in Snapshot `v0.1.0`

### 1. `nyc_tlc_yellow_2023`

- **Publisher**: New York City Taxi and Limousine Commission (TLC)
- **Official Data Page**: https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page
- **Source File (Jan 2023)**: `https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2023-01.parquet`
- **Governing Terms**: NYC Open Data (Local Law 11 of 2012) and [NYC.gov Terms of Use](https://www.nyc.gov/home/terms-of-use.page)
- **Attribution**: Data provided by the New York City Taxi and Limousine Commission (TLC), collected by authorized TPEP technology providers.
- **Official Publisher Disclaimer**: *"The trip data was not created by the TLC, and TLC makes no representations as to the accuracy of these data."*
- **Redistribution Policy**: `redistribution_allowed: false` in manifest.

### 2. `gh_archive_2024_01`

- **Publisher**: GH Archive (public GitHub Events timeline)
- **Official Data Page**: https://www.gharchive.org/
- **Source Files**: `https://data.gharchive.org/2024-01-15-{12,13,14,15}.json.gz`
- **Governing Terms**: GH Archive code is MIT-licensed and docs are CC-BY-4.0 ([`igrigorik/gharchive.org#license`](https://github.com/igrigorik/gharchive.org#license)).
- **Attribution**: Public GitHub timeline archive collected by GH Archive (`https://www.gharchive.org/`).
- **Content-stripping Notice**: During preparation, only 10 structured event metadata columns are retained; `payload` bodies (code snippets, commit messages, emails, comments) are dropped to avoid third-party content licensing and personal-data exposure.
- **Redistribution Policy**: `redistribution_allowed: false` in manifest.

### 3. `wikimedia_pageviews_2024_01`

- **Publisher**: Wikimedia Foundation Analytics
- **Official Data Page**: https://dumps.wikimedia.org/other/pageviews/readme.html
- **Source File**: `https://dumps.wikimedia.org/other/pageviews/2024/2024-01/pageviews-20240115-120000.gz`
- **Governing Terms**: [CC0 1.0 Universal (Public Domain Dedication)](https://creativecommons.org/publicdomain/zero/1.0/)
- **Attribution**: Wikimedia Foundation Analytics hourly pageviews dataset (CC0 1.0).
- **Redistribution Policy**: `redistribution_allowed: false` in manifest (catalog stores metadata, digests, and preparation code only).

## Rejected / Removed Sources

- **ClickBench `hits`** (`ClickHouse/ClickBench`): **Removed** — licensed under `CC BY-NC-SA 4.0` (NonCommercial), which conflicts with commercial use and MIT downstream users of `ltseq`.
- **Hugging Face `ananttripathiak/NYC-TAXI-Parquet-Dataframe`**: **Rejected** — unofficial third-party repack with blank README and unverified `license: mit` tag.
