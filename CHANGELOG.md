# Changelog

Snapshots are immutable once tagged. Older manifests under `manifests/snapshots/` are always preserved when new snapshots are added.

## v0.1.0 (Initial Snapshot)

- **Status**: Manifests and tooling delivered in PR; Git tag `v0.1.0` to be created on `main` after merge.
- **Catalog tooling**: `ltseq-benchmark-datasets` `0.1.0` (Python `3.13.18`, PyArrow `27.0.0`).
- **Onboarded dataset**: `nyc_tlc_yellow_2023` (NYC TLC Yellow Taxi Trip Records, January 2023)
  - Canonical manifest digest: `abf03211273ba2f4442128bfe25683c275a222c96241bfe227af281a83bc900b`
  - Upstream source: `https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2023-01.parquet` (`47,673,370` bytes, SHA-256 `32df6f67578fa86c484a6b5ef23a5281992ff085521082340b0f9e5889e9a572`, `Last-Modified: Mon, 20 Mar 2023 20:46:51 GMT`)
  - Profiles:
    - `small`: `100,000` rows (`uniform_stride`), `row_group_size=16,384` (7 row groups), `original` + `ordered` variants
    - `large`: `3,066,766` rows (`full`), `row_group_size=65,536` (47 row groups), `original` + `ordered` variants
- **Verification**:
  - Verified identical schema (19 columns), `row_count`, and `row_multiset_digest` between `original` and `ordered` variants for both profiles.
  - Verified physical sort order across intra-row-group and cross-row-group seams with `nulls_last` semantics.
  - Verified clean HTTPS fetch, SHA-256 check, offline cache replay (`fetch=0.0`), and failure modes (corrupted raw/prepared cache, changed upstream bytes, HTTP 503 / refused connection, missing offline cache, manifest digest mismatch).

### Post-merge Tagging Command

After merging to `main`, create the independent snapshot tag:

```bash
git checkout main
git pull --ff-only
git tag -a v0.1.0 -m "Benchmark dataset catalog snapshot v0.1.0 (nyc_tlc_yellow_2023)"
git push origin v0.1.0
```
