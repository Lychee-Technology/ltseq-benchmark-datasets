"""Integration tests for fetch, offline replay, corrupted cache, upstream drift, and unavailable sources."""

from __future__ import annotations

import copy
import json
import socket
from pathlib import Path

import pytest

from ltseq_datasets import (
    CacheMissingOfflineError,
    CorruptedCacheError,
    ReasonCode,
    SourceFileSpec,
    SourceUnavailableError,
    UpstreamBytesChangedError,
    canonical_manifest_digest,
    fetch_source,
    materialize,
    raw_cache_path,
)


def _flip_byte(path: Path) -> None:
    data = bytearray(path.read_bytes())
    data[len(data) // 2] ^= 0x01
    path.write_bytes(bytes(data))


def test_clean_fetch_prepare_verify_and_offline_replay(synthetic_catalog, tmp_path: Path) -> None:
    catalog_root, _, digest, _ = synthetic_catalog
    cache_dir = tmp_path / "cache"

    first = materialize(
        catalog_root,
        "v0.1.0",
        "fixture_events",
        "small",
        cache_dir=cache_dir,
        offline=False,
        expected_manifest_digest=digest,
    )
    assert first["status"] == "ok"
    assert first["suppress_comparison"] is False
    assert first["replayed_from_prepared_cache"] is False
    assert (
        first["variants"]["original"]["row_multiset_digest"]
        == first["variants"]["ordered"]["row_multiset_digest"]
    )
    for key in (
        "fetch",
        "verify_raw",
        "prepare_original",
        "prepare_ordered",
        "verify_prepared",
        "total_preparation",
    ):
        assert first["timing_seconds"][key] >= 0.0

    # Offline replay produces identical digests with fetch == 0.0
    replay = materialize(
        catalog_root,
        "v0.1.0",
        "fixture_events",
        "small",
        cache_dir=cache_dir,
        offline=True,
        expected_manifest_digest=digest,
    )
    assert replay["status"] == "ok"
    assert replay["replayed_from_prepared_cache"] is True
    assert replay["timing_seconds"]["fetch"] == 0.0
    assert replay["timing_seconds"]["verify_prepared"] > 0.0
    for vname in ("original", "ordered"):
        for field in ("file_sha256", "row_order_digest", "row_multiset_digest"):
            assert replay["variants"][vname][field] == first["variants"][vname][field]


def test_corrupted_raw_cache_fails_loudly_in_both_modes(synthetic_catalog, tmp_path: Path) -> None:
    catalog_root, manifest_dict, digest, _ = synthetic_catalog
    cache_dir = tmp_path / "cache"
    src = manifest_dict["sources"][0]
    spec = SourceFileSpec(**src)

    fetch_source(spec, cache_dir, offline=False)
    cached_file = raw_cache_path(cache_dir, spec)
    _flip_byte(cached_file)

    for offline in (False, True):
        with pytest.raises(CorruptedCacheError) as exc_info:
            materialize(
                catalog_root,
                "v0.1.0",
                "fixture_events",
                "small",
                cache_dir=cache_dir,
                offline=offline,
                expected_manifest_digest=digest,
            )
        assert exc_info.value.reason_code == ReasonCode.CORRUPTED_CACHE
        assert exc_info.value.suppress_comparison is True


def test_corrupted_prepared_cache_fails_loudly(synthetic_catalog, tmp_path: Path) -> None:
    catalog_root, _, digest, _ = synthetic_catalog
    cache_dir = tmp_path / "cache"

    first = materialize(
        catalog_root,
        "v0.1.0",
        "fixture_events",
        "small",
        cache_dir=cache_dir,
        expected_manifest_digest=digest,
    )
    prepared_file = Path(first["variants"]["ordered"]["path"])
    _flip_byte(prepared_file)

    with pytest.raises(CorruptedCacheError) as exc_info:
        materialize(
            catalog_root,
            "v0.1.0",
            "fixture_events",
            "small",
            cache_dir=cache_dir,
            offline=True,
            expected_manifest_digest=digest,
        )
    assert exc_info.value.reason_code == ReasonCode.CORRUPTED_CACHE
    assert exc_info.value.suppress_comparison is True


def test_changed_upstream_bytes_rejected_without_installing_cache(
    synthetic_catalog, tmp_path: Path
) -> None:
    _, manifest_dict, _, base_url = synthetic_catalog
    cache_dir = tmp_path / "cache"
    src_dict = copy.deepcopy(manifest_dict["sources"][0])
    src_dict["url"] = f"{base_url}/changed.parquet"
    spec = SourceFileSpec(**src_dict)

    with pytest.raises(UpstreamBytesChangedError) as exc_info:
        fetch_source(spec, cache_dir, offline=False)
    assert exc_info.value.reason_code == ReasonCode.UPSTREAM_BYTES_CHANGED
    assert exc_info.value.suppress_comparison is True

    target = raw_cache_path(cache_dir, spec)
    assert not target.exists()
    assert list(target.parent.glob("*.part.*")) == []


def test_unavailable_source_http_503_and_connection_refused(
    synthetic_catalog, tmp_path: Path
) -> None:
    _, manifest_dict, _, base_url = synthetic_catalog
    cache_dir = tmp_path / "cache"

    src_503 = copy.deepcopy(manifest_dict["sources"][0])
    src_503["url"] = f"{base_url}/unavailable.parquet"
    with pytest.raises(SourceUnavailableError) as exc_503:
        fetch_source(SourceFileSpec(**src_503), cache_dir, offline=False, timeout_seconds=5.0)
    assert exc_503.value.reason_code == ReasonCode.SOURCE_UNAVAILABLE
    assert exc_503.value.suppress_comparison is True

    # Find an unused localhost port to test connection refused.
    sock = socket.socket()
    sock.bind(("127.0.0.1", 0))
    closed_port = sock.getsockname()[1]
    sock.close()

    src_refused = copy.deepcopy(manifest_dict["sources"][0])
    src_refused["url"] = f"http://127.0.0.1:{closed_port}/missing.parquet"
    with pytest.raises(SourceUnavailableError) as exc_ref:
        fetch_source(SourceFileSpec(**src_refused), cache_dir, offline=False, timeout_seconds=2.0)
    assert exc_ref.value.reason_code == ReasonCode.SOURCE_UNAVAILABLE
    assert exc_ref.value.suppress_comparison is True


def test_offline_missing_cache_never_substitutes_generated_data(
    synthetic_catalog, tmp_path: Path
) -> None:
    catalog_root, manifest_dict, digest, _ = synthetic_catalog
    empty_cache = tmp_path / "empty_cache"

    with pytest.raises(CacheMissingOfflineError) as exc_info:
        materialize(
            catalog_root,
            "v0.1.0",
            "fixture_events",
            "small",
            cache_dir=empty_cache,
            offline=True,
            expected_manifest_digest=digest,
        )
    assert exc_info.value.reason_code == ReasonCode.CACHE_MISSING_OFFLINE
    assert exc_info.value.suppress_comparison is True
    assert not list(empty_cache.rglob("*.parquet"))
    # Verify manifest digest helper agrees
    assert canonical_manifest_digest(manifest_dict) == digest
    assert json.loads(json.dumps(exc_info.value.to_dict()))["suppress_comparison"] is True
