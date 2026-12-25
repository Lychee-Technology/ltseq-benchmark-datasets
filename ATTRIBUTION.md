# Data Attribution & Terms

This repository never commits upstream or prepared dataset files to Git. For Tiers **D** and **B** (`distribution: "release_asset"`), stable canonical Parquet v2 + ZSTD assets (`< 2 GiB` each) are published as GitHub Release assets alongside pinned SHA-256 manifests. For Tier **C** (`distribution: "rebuild_only"`), only manifests and deterministic rebuild scripts are provided.

## Onboarded Datasets in Snapshot `v0.1.0`

### 1. NYC TLC Datasets (`nyc_tlc_yellow_2023`, `nyc_tlc_yellow_2025`, `nyc_tlc_fhvhv_2025_h1`)

- **Publisher**: New York City Taxi and Limousine Commission (TLC)
- **Official Data Page**: https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page
- **Source Files**:
  - `nyc_tlc_yellow_2023`: `yellow_tripdata_2023-01.parquet` (Tier D, `release_asset`)
  - `nyc_tlc_yellow_2025`: `yellow_tripdata_2025-{01..12}.parquet` (Tier B `large`, `release_asset`; uniform 20-col schema era #4)
  - `nyc_tlc_fhvhv_2025_h1`: `fhvhv_tripdata_2025-{01..06}.parquet` (Tier D `small` & Tier B `medium` 35M `release_asset`; Tier C `large` **`rebuild_only`**; uniform 25-col schema era #4)
  - Base URL: `https://d37ci6vzurychx.cloudfront.net/trip-data/`
- **Governing Terms**: NYC Open Data (Local Law 11 of 2012) and [NYC.gov Terms of Use](https://www.nyc.gov/home/terms-of-use.page)
- **Attribution**: Data provided by the New York City Taxi and Limousine Commission (TLC), collected by authorized TPEP/FHVHV technology providers.
- **Official Publisher Disclaimer**: *"The trip data was not created by the TLC, and TLC makes no representations as to the accuracy of these data."*
- **Redistribution Policy**: `redistribution_allowed: true` for public-record TLC data; Tier C `large` files remain `rebuild_only` due to the GitHub Release `2 GiB` per-asset limit.

### 2. `gh_archive_2024_01` (Pseudonymized, Option 1A)

- **Publisher**: GH Archive (public GitHub Events timeline)
- **Official Data Page**: https://www.gharchive.org/
- **Source Files**: `https://data.gharchive.org/2024-01-15-{12,13,14,15}.json.gz`
- **Governing Terms**: GH Archive's code is MIT-licensed and its docs are CC-BY-4.0 ([`igrigorik/gharchive.org#license`](https://github.com/igrigorik/gharchive.org#license)). The upstream GitHub event stream itself carries **no uniform open data license** and may contain material subject to third-party rights and GitHub Terms of Service.
- **Attribution**: Public GitHub timeline archive collected by GH Archive (`https://www.gharchive.org/`).
- **Privacy Mitigation & Pseudonymization Notice (`gh_archive_pseudonymize_v1`)**:
  - Event `payload` bodies (code snippets, commit messages, emails, comments) are dropped during ingestion.
  - All personal and repository identifiers are deterministically replaced before writing any Release Parquet asset:
    - `id` → sequential surrogate integer `1..N`
    - `actor_id`, `repo_id`, `org_id` → salted `DENSE_RANK()` surrogate `INT64` values (preserving exact `NULL` positions on `org_id`)
    - `actor_login` → `actor_<sha256_prefix12>`
    - `org_login` → `NULL` if null, else `org_<sha256_prefix12>`
    - `repo_name` → `owner_<sha256_prefix12>/repo_<sha256_prefix12>` (preserves shared-owner prefix structure)
  - Non-PII event metadata (`event_type`, `public`, and real `created_at`) is preserved verbatim; shifting `created_at` deterministically adds no security when the source window is public.
  - **Takedown / Privacy Contact**: Released Parquet assets contain zero raw usernames, organization names, repository names, GitHub IDs, or payload text. This is deterministic pseudonymization to scrub direct identifiers while preserving reproducible verification; because the upstream archive, row order (`id`), and salt are public, records remain linkable back to the public upstream archive. Anyone requesting removal of a derived release asset may open an issue in [`Lychee-Technology/ltseq-benchmark-datasets`](https://github.com/Lychee-Technology/ltseq-benchmark-datasets/issues).
- **Redistribution Policy**: `redistribution_allowed: true` — this repository does not host or redistribute raw upstream GH Archive files. GitHub Releases (`Tier D release_asset`) publish only a payload-stripped, deterministically pseudonymized structural-metadata derivative (`gh_archive_pseudonymize_v1`) for internal regression benchmarking, with an issue-based takedown removal channel.

### 3. Wikimedia Pageviews (`wikimedia_pageviews_2024_01`, `wikimedia_pageviews_2024_01_6h`)

- **Publisher**: Wikimedia Foundation Analytics
- **Official Data Page**: https://dumps.wikimedia.org/other/pageviews/readme.html
- **Source Files**:
  - `wikimedia_pageviews_2024_01`: `pageviews-20240115-120000.gz` (Tier D, `release_asset`)
  - `wikimedia_pageviews_2024_01_6h`: `pageviews-20240115-{12..17}0000.gz` (Tier B `large`, `release_asset`)
  - Base URL: `https://dumps.wikimedia.org/other/pageviews/2024/2024-01/`
- **Governing Terms**: [CC0 1.0 Universal (Public Domain Dedication)](https://creativecommons.org/publicdomain/zero/1.0/)
- **Attribution**: Wikimedia Foundation Analytics hourly pageviews dataset (CC0 1.0).
- **Redistribution Policy**: `redistribution_allowed: true` (CC0 1.0 public domain).

## Rejected / Removed Sources

- **ClickBench `hits`** (`ClickHouse/ClickBench`): **Removed** — licensed under `CC BY-NC-SA 4.0` (NonCommercial), which conflicts with commercial use and MIT downstream users of `ltseq`.
- **Hugging Face `ananttripathiak/NYC-TAXI-Parquet-Dataframe`**: **Rejected** — unofficial third-party repack with blank README and unverified `license: mit` tag.
