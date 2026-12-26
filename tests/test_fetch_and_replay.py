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
        "v0.2.0",
        "fixture_events",
        "small",
        cache_dir=cache_dir,
        offline=False,
        prefer_release=False,
        expected_manifest_digest=digest,
    )
    assert first["status"] == "ok"
    assert first["suppress_comparison"] is False
    assert first["replayed_from_prepared_cache"] is False
    assert first["materialization_mode"] == "rebuilt_from_source"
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
        "v0.2.0",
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
                "v0.2.0",
                "fixture_events",
                "small",
                cache_dir=cache_dir,
                offline=offline,
                prefer_release=False,
                expected_manifest_digest=digest,
            )
        assert exc_info.value.reason_code == ReasonCode.CORRUPTED_CACHE
        assert exc_info.value.suppress_comparison is True


def test_corrupted_prepared_cache_fails_loudly(synthetic_catalog, tmp_path: Path) -> None:
    catalog_root, _, digest, _ = synthetic_catalog
    cache_dir = tmp_path / "cache"

    first = materialize(
        catalog_root,
        "v0.2.0",
        "fixture_events",
        "small",
        cache_dir=cache_dir,
        prefer_release=False,
        expected_manifest_digest=digest,
    )
    prepared_file = Path(first["variants"]["ordered"]["path"])
    _flip_byte(prepared_file)

    with pytest.raises(CorruptedCacheError) as exc_info:
        materialize(
            catalog_root,
            "v0.2.0",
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
        fetch_source(
            SourceFileSpec(**src_503),
            cache_dir,
            offline=False,
            timeout_seconds=5.0,
            retry_backoff_seconds=0.0,
        )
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
        fetch_source(
            SourceFileSpec(**src_refused),
            cache_dir,
            offline=False,
            timeout_seconds=2.0,
            retry_backoff_seconds=0.0,
        )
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
            "v0.2.0",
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


def test_release_asset_fetch_tamper_rejection_skip_build_and_verify_mode(
    synthetic_catalog, tmp_path: Path
) -> None:
    import http.server
    import threading

    from ltseq_datasets import export_release_bundle

    catalog_root, manifest_dict, digest, _ = synthetic_catalog
    build_cache = tmp_path / "build_cache"
    built = materialize(
        catalog_root,
        "v0.2.0",
        "fixture_events",
        "small",
        cache_dir=build_cache,
        rebuild_from_source=True,
        expected_manifest_digest=digest,
    )
    orig_bytes = Path(built["variants"]["original"]["path"]).read_bytes()
    ord_bytes = Path(built["variants"]["ordered"]["path"]).read_bytes()
    bad_ord = bytearray(ord_bytes)
    bad_ord[len(bad_ord) // 2] ^= 0xFF

    routes = {
        "/rel/fixture_original.parquet": orig_bytes,
        "/rel/fixture_ordered.parquet": ord_bytes,
        "/rel_bad/fixture_original.parquet": orig_bytes,
        "/rel_bad/fixture_ordered.parquet": bytes(bad_ord),
    }

    class _RelHandler(http.server.BaseHTTPRequestHandler):
        def do_GET(self) -> None:  # noqa: N802
            body = routes.get(self.path)
            if body is None:
                self.send_response(404)
                self.end_headers()
                return
            self.send_response(200)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, format: str, *args) -> None:  # noqa: A002
            return

    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _RelHandler)
    port = server.server_address[1]
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        # Write a catalog pointing at the local release server.
        rel_root = tmp_path / "rel_catalog"
        snap_dir = rel_root / "manifests" / "snapshots" / "v0.2.0"
        snap_dir.mkdir(parents=True)
        rel_manifest = copy.deepcopy(manifest_dict)
        for var in rel_manifest["profiles"]["small"]["variants"].values():
            var["release_asset_url"] = f"http://127.0.0.1:{port}/rel/{var['filename']}"
        rel_digest = canonical_manifest_digest(rel_manifest)
        (snap_dir / "fixture_events.json").write_text(json.dumps(rel_manifest), encoding="utf-8")
        (snap_dir / "snapshot.json").write_text(
            json.dumps(
                {
                    "manifest_version": 1,
                    "snapshot_id": "v0.2.0",
                    "created_at": "2026-12-24T00:00:00Z",
                    "datasets": [
                        {
                            "dataset_id": "fixture_events",
                            "manifest_file": "fixture_events.json",
                            "manifest_digest": rel_digest,
                        }
                    ],
                }
            ),
            encoding="utf-8",
        )

        # 1. Prefer release asset over raw source rebuild.
        rel_cache = tmp_path / "rel_cache"
        rep = materialize(
            rel_root,
            "v0.2.0",
            "fixture_events",
            "small",
            cache_dir=rel_cache,
            prefer_release=True,
            verify_mode="sha256",
            expected_manifest_digest=rel_digest,
        )
        assert rep["materialization_mode"] == "release_asset"
        assert rep["timing_seconds"]["fetch"] == 0.0
        assert rep["timing_seconds"]["fetch_release"] > 0.0
        assert rep["verify_mode"] == "sha256"

        # 2. Cached replay with verify_mode=sha256 catches corruption.
        _flip_byte(Path(rep["variants"]["ordered"]["path"]))
        with pytest.raises(CorruptedCacheError):
            materialize(
                rel_root,
                "v0.2.0",
                "fixture_events",
                "small",
                cache_dir=rel_cache,
                skip_build=True,
                verify_mode="sha256",
                expected_manifest_digest=rel_digest,
            )

        # 3. skip_build with missing cache fails loudly with CACHE_MISSING_OFFLINE.
        with pytest.raises(CacheMissingOfflineError):
            materialize(
                rel_root,
                "v0.2.0",
                "fixture_events",
                "small",
                cache_dir=tmp_path / "missing_cache",
                skip_build=True,
                expected_manifest_digest=rel_digest,
            )

        # 4. skip_build succeeds via explicit local_file_overrides.
        ov_rep = materialize(
            rel_root,
            "v0.2.0",
            "fixture_events",
            "small",
            cache_dir=tmp_path / "missing_cache",
            skip_build=True,
            verify_mode="sha256",
            local_file_overrides={
                "original": Path(built["variants"]["original"]["path"]),
                "ordered": Path(built["variants"]["ordered"]["path"]),
            },
            expected_manifest_digest=rel_digest,
        )
        assert ov_rep["replayed_from_prepared_cache"] is True
        assert ov_rep["materialization_mode"] == "cached_replay"

        # 5. Tampered release asset rejected without installing cache.
        bad_root = tmp_path / "bad_rel_catalog"
        bad_snap = bad_root / "manifests" / "snapshots" / "v0.2.0"
        bad_snap.mkdir(parents=True)
        bad_manifest = copy.deepcopy(manifest_dict)
        for var in bad_manifest["profiles"]["small"]["variants"].values():
            var["release_asset_url"] = f"http://127.0.0.1:{port}/rel_bad/{var['filename']}"
        bad_digest = canonical_manifest_digest(bad_manifest)
        (bad_snap / "fixture_events.json").write_text(json.dumps(bad_manifest), encoding="utf-8")
        (bad_snap / "snapshot.json").write_text(
            json.dumps(
                {
                    "manifest_version": 1,
                    "snapshot_id": "v0.2.0",
                    "created_at": "2026-12-24T00:00:00Z",
                    "datasets": [
                        {
                            "dataset_id": "fixture_events",
                            "manifest_file": "fixture_events.json",
                            "manifest_digest": bad_digest,
                        }
                    ],
                }
            ),
            encoding="utf-8",
        )
        with pytest.raises(UpstreamBytesChangedError):
            materialize(
                bad_root,
                "v0.2.0",
                "fixture_events",
                "small",
                cache_dir=tmp_path / "bad_cache",
                prefer_release=True,
                expected_manifest_digest=bad_digest,
            )

        # 6. export_release_bundle(..., include_assets=True) copies release_asset Parquet files.
        out_bundle = tmp_path / "bundle_with_assets"
        exp = export_release_bundle(
            catalog_root, "v0.2.0", out_bundle, cache_dir=build_cache, include_assets=True
        )
        assert exp["contains_data_files"] is True
        assert sorted(exp["exported_assets"]) == [
            "fixture_ordered.parquet",
            "fixture_original.parquet",
        ]
        assert exp["skipped_rebuild_only"] == []
        assert (out_bundle / "fixture_ordered.parquet").is_file()
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)


def test_rebuild_from_source_forces_rebuild_and_rejects_conflict(
    synthetic_catalog, tmp_path: Path
) -> None:
    from ltseq_datasets import ManifestError

    catalog_root, _, digest, _ = synthetic_catalog
    cache_dir = tmp_path / "cache"

    first = materialize(
        catalog_root,
        "v0.2.0",
        "fixture_events",
        "small",
        cache_dir=cache_dir,
        rebuild_from_source=True,
        expected_manifest_digest=digest,
    )
    second = materialize(
        catalog_root,
        "v0.2.0",
        "fixture_events",
        "small",
        cache_dir=cache_dir,
        rebuild_from_source=True,
        expected_manifest_digest=digest,
    )
    for rep in (first, second):
        assert rep["materialization_mode"] == "rebuilt_from_source"
        assert rep["replayed_from_prepared_cache"] is False

    with pytest.raises(ManifestError, match="skip_build and rebuild_from_source"):
        materialize(
            catalog_root,
            "v0.2.0",
            "fixture_events",
            "small",
            cache_dir=cache_dir,
            skip_build=True,
            rebuild_from_source=True,
            expected_manifest_digest=digest,
        )


def test_failed_rebuild_does_not_install_unverified_file_into_cache(
    synthetic_catalog, tmp_path: Path
) -> None:
    from ltseq_datasets import VerificationError

    catalog_root, manifest_dict, good_digest, _ = synthetic_catalog
    bad_root = tmp_path / "bad_catalog"
    bad_snap = bad_root / "manifests" / "snapshots" / "v0.2.0"
    bad_snap.mkdir(parents=True)
    bad_manifest = copy.deepcopy(manifest_dict)
    bad_manifest["profiles"]["small"]["variants"]["ordered"]["file_sha256"] = "0" * 64
    bad_digest = canonical_manifest_digest(bad_manifest)
    (bad_snap / "fixture_events.json").write_text(json.dumps(bad_manifest), encoding="utf-8")
    (bad_snap / "snapshot.json").write_text(
        json.dumps(
            {
                "manifest_version": 1,
                "snapshot_id": "v0.2.0",
                "created_at": "2026-12-24T00:00:00Z",
                "datasets": [
                    {
                        "dataset_id": "fixture_events",
                        "manifest_file": "fixture_events.json",
                        "manifest_digest": bad_digest,
                    }
                ],
            }
        ),
        encoding="utf-8",
    )

    cache_dir = tmp_path / "cache"
    for _ in range(2):
        with pytest.raises(VerificationError) as exc_info:
            materialize(
                bad_root,
                "v0.2.0",
                "fixture_events",
                "small",
                cache_dir=cache_dir,
                rebuild_from_source=True,
                expected_manifest_digest=bad_digest,
            )
        assert exc_info.value.reason_code == ReasonCode.OUTPUT_DIGEST_MISMATCH
        prepared_dir = cache_dir / "prepared"
        assert not prepared_dir.exists() or not list(prepared_dir.rglob("*.parquet"))
        assert not prepared_dir.exists() or not list(prepared_dir.rglob("*.stage.*"))

    # Subsequent run with the fixed manifest succeeds without manual cache cleanup.
    ok = materialize(
        catalog_root,
        "v0.2.0",
        "fixture_events",
        "small",
        cache_dir=cache_dir,
        rebuild_from_source=True,
        expected_manifest_digest=good_digest,
    )
    assert ok["status"] == "ok"
    assert ok["materialization_mode"] == "rebuilt_from_source"


def test_duckdb_version_mismatch_fails_fast_before_rebuild(
    synthetic_catalog, tmp_path: Path
) -> None:
    from ltseq_datasets import VerificationError

    _, manifest_dict, _, _ = synthetic_catalog
    wrong_root = tmp_path / "wrong_duckdb_catalog"
    snap_dir = wrong_root / "manifests" / "snapshots" / "v0.2.0"
    snap_dir.mkdir(parents=True)
    wrong_manifest = copy.deepcopy(manifest_dict)
    wrong_manifest["tool_versions"]["duckdb"] = "1.5.5"
    wrong_digest = canonical_manifest_digest(wrong_manifest)
    (snap_dir / "fixture_events.json").write_text(json.dumps(wrong_manifest), encoding="utf-8")
    (snap_dir / "snapshot.json").write_text(
        json.dumps(
            {
                "manifest_version": 1,
                "snapshot_id": "v0.2.0",
                "created_at": "2026-12-24T00:00:00Z",
                "datasets": [
                    {
                        "dataset_id": "fixture_events",
                        "manifest_file": "fixture_events.json",
                        "manifest_digest": wrong_digest,
                    }
                ],
            }
        ),
        encoding="utf-8",
    )

    cache_dir = tmp_path / "cache"
    with pytest.raises(VerificationError, match="DuckDB version mismatch") as exc_info:
        materialize(
            wrong_root,
            "v0.2.0",
            "fixture_events",
            "small",
            cache_dir=cache_dir,
            rebuild_from_source=True,
            expected_manifest_digest=wrong_digest,
        )
    assert exc_info.value.reason_code == ReasonCode.OUTPUT_DIGEST_MISMATCH
    assert not (cache_dir / "raw").exists()


def test_truncated_download_reported_as_source_unavailable(tmp_path: Path) -> None:
    import http.server
    import threading

    from ltseq_datasets import (
        BoundaryStats,
        OrderingSpec,
        VariantSpec,
        fetch_release_asset,
    )

    payload = b"x" * 1000

    class _TruncatedHandler(http.server.BaseHTTPRequestHandler):
        def do_GET(self) -> None:  # noqa: N802
            self.send_response(200)
            self.send_header("Content-Length", "5000")
            self.end_headers()
            self.wfile.write(payload)
            self.wfile.flush()
            self.close_connection = True

        def log_message(self, format: str, *args) -> None:  # noqa: A002
            return

    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _TruncatedHandler)
    port = server.server_address[1]
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        url = f"http://127.0.0.1:{port}/truncated.parquet"
        src = SourceFileSpec("trunc", "truncated.parquet", url, "r1", 5000, "a" * 64, "parquet")
        cache_dir = tmp_path / "cache"
        with pytest.raises(SourceUnavailableError) as src_exc:
            fetch_source(
                src, cache_dir, offline=False, timeout_seconds=5.0, retry_backoff_seconds=0.0
            )
        assert src_exc.value.reason_code == ReasonCode.SOURCE_UNAVAILABLE
        target = raw_cache_path(cache_dir, src)
        assert not target.exists()
        assert list(target.parent.glob("*.part.*")) == []

        variant = VariantSpec(
            name="original",
            filename="truncated.parquet",
            ordering=OrderingSpec("source", (), "nulls_last", "tie"),
            row_count=1,
            row_groups=1,
            size_bytes=5000,
            file_sha256="a" * 64,
            row_order_digest="b" * 64,
            row_multiset_digest="c" * 64,
            boundary_stats=BoundaryStats("k", 1, 1, 0, 1, 1.0, 1, 1.0),
            release_asset_url=url,
        )
        dest = tmp_path / "rel" / "truncated.parquet"
        with pytest.raises(SourceUnavailableError) as rel_exc:
            fetch_release_asset(
                variant, dest, offline=False, timeout_seconds=5.0, retry_backoff_seconds=0.0
            )
        assert rel_exc.value.reason_code == ReasonCode.SOURCE_UNAVAILABLE
        assert not dest.exists()
        assert list(dest.parent.glob("*.part.*")) == []
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)


def test_materialize_accepts_explicit_catalog_config_without_autodiscovery(
    synthetic_catalog, tmp_path: Path
) -> None:
    from ltseq_datasets import DEFAULT_CONFIG_FILENAME, load_config

    catalog_root, _, digest, _ = synthetic_catalog
    # Placing a config file in catalog_root must NOT affect materialize() when config=None.
    cat_cfg = catalog_root / DEFAULT_CONFIG_FILENAME
    cat_cfg.write_text(json.dumps({"skip_build_tiers": ["D"], "offline": True}), encoding="utf-8")

    build_cache = tmp_path / "build_cache"
    built = materialize(
        catalog_root,
        "v0.2.0",
        "fixture_events",
        "small",
        cache_dir=build_cache,
        prefer_release=False,
        expected_manifest_digest=digest,
    )
    assert built["status"] == "ok"
    assert built["materialization_mode"] == "rebuilt_from_source"

    # Passing config=load_config(...) explicitly applies JSON config + env overrides.
    explicit_cfg_path = tmp_path / "api_config.json"
    explicit_cfg_path.write_text(
        json.dumps(
            {
                "cache_dir": str(tmp_path / "empty_cache"),
                "skip_build_tiers": ["D"],
                "verify_mode": "sha256",
            }
        ),
        encoding="utf-8",
    )
    cfg_missing = load_config(config_file=explicit_cfg_path)
    with pytest.raises(CacheMissingOfflineError):
        materialize(
            catalog_root,
            "v0.2.0",
            "fixture_events",
            "small",
            config=cfg_missing,
            expected_manifest_digest=digest,
        )

    # Explicit local_files override in JSON config works via config=...
    explicit_cfg_path.write_text(
        json.dumps(
            {
                "cache_dir": str(tmp_path / "empty_cache"),
                "skip_build_tiers": ["D"],
                "verify_mode": "sha256",
                "local_files": {
                    "fixture_events": {
                        "small": {
                            "original": built["variants"]["original"]["path"],
                            "ordered": built["variants"]["ordered"]["path"],
                        }
                    }
                },
            }
        ),
        encoding="utf-8",
    )
    cfg_ov = load_config(config_file=explicit_cfg_path)
    replayed = materialize(
        catalog_root,
        "v0.2.0",
        "fixture_events",
        "small",
        config=cfg_ov,
        expected_manifest_digest=digest,
    )
    assert replayed["replayed_from_prepared_cache"] is True
    assert replayed["verify_mode"] == "sha256"

    # Explicit kwargs override config values (verify_mode=full overrides sha256).
    replayed_full = materialize(
        catalog_root,
        "v0.2.0",
        "fixture_events",
        "small",
        config=cfg_ov,
        verify_mode="full",
        expected_manifest_digest=digest,
    )
    assert replayed_full["verify_mode"] == "full"


def test_python_api_rejects_unknown_local_file_overrides(synthetic_catalog, tmp_path: Path) -> None:
    from ltseq_datasets import (
        DatasetManifest,
        ManifestError,
        load_config,
        prepare_profile,
        verify_profile,
    )

    catalog_root, manifest_dict, digest, _ = synthetic_catalog
    manifest = DatasetManifest.from_dict(manifest_dict)
    cache_dir = tmp_path / "cache"
    built = materialize(
        catalog_root,
        "v0.2.0",
        "fixture_events",
        "small",
        cache_dir=cache_dir,
        prefer_release=False,
        expected_manifest_digest=digest,
    )
    orig_path = Path(built["variants"]["original"]["path"])
    ord_path = Path(built["variants"]["ordered"]["path"])

    # materialize(..., config=...) rejects mistyped dataset/profile/variant keys.
    for name, local_files, match in [
        (
            "bad_ds",
            {"fixture_typo": {"small": {"original": str(orig_path)}}},
            "Unknown dataset",
        ),
        (
            "bad_prof",
            {"fixture_events": {"meduim": {"original": str(orig_path)}}},
            "Unknown profile",
        ),
        (
            "bad_var",
            {"fixture_events": {"small": {"orginal": str(orig_path)}}},
            "Unknown variant",
        ),
    ]:
        cfg_file = tmp_path / f"{name}.json"
        cfg_file.write_text(json.dumps({"local_files": local_files}), encoding="utf-8")
        cfg = load_config(config_file=cfg_file)
        with pytest.raises(ManifestError, match=match):
            materialize(
                catalog_root,
                "v0.2.0",
                "fixture_events",
                "small",
                config=cfg,
                expected_manifest_digest=digest,
            )

    # prepare_profile and verify_profile reject unknown variant override keys.
    bad_overrides = {"orginal": orig_path}
    with pytest.raises(ManifestError, match="Unknown variant override"):
        prepare_profile(
            manifest,
            digest,
            "small",
            tmp_path / "empty_cache",
            local_file_overrides=bad_overrides,
        )
    with pytest.raises(ManifestError, match="Unknown variant override"):
        verify_profile(
            manifest,
            digest,
            "small",
            tmp_path / "empty_cache",
            local_file_overrides=bad_overrides,
        )

    # Case-insensitive valid override keys are accepted.
    verified = verify_profile(
        manifest,
        digest,
        "small",
        tmp_path / "empty_cache",
        local_file_overrides={"ORIGINAL": orig_path, "Ordered": ord_path},
    )
    assert verified["status"] == "ok"


def test_fetch_retries_transient_503_and_truncated_response_then_succeeds(
    tmp_path: Path,
) -> None:
    import hashlib
    import http.server
    import threading

    from ltseq_datasets import BoundaryStats, OrderingSpec, VariantSpec, fetch_release_asset

    payload = b"ok-payload-bytes" * 64
    payload_sha = hashlib.sha256(payload).hexdigest()
    counts = {"src": 0, "rel": 0}

    class _FlakyHandler(http.server.BaseHTTPRequestHandler):
        def do_GET(self) -> None:  # noqa: N802
            if self.path == "/flaky_src.parquet":
                counts["src"] += 1
                if counts["src"] == 1:
                    self.send_response(503)
                    self.end_headers()
                    return
                if counts["src"] == 2:
                    self.send_response(200)
                    self.send_header("Content-Length", str(len(payload)))
                    self.end_headers()
                    self.wfile.write(payload[:100])
                    self.wfile.flush()
                    self.close_connection = True
                    return
            elif self.path == "/flaky_rel.parquet":
                counts["rel"] += 1
                if counts["rel"] == 1:
                    self.send_response(503)
                    self.end_headers()
                    return
            else:
                self.send_response(404)
                self.end_headers()
                return

            self.send_response(200)
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

        def log_message(self, format: str, *args) -> None:  # noqa: A002
            return

    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _FlakyHandler)
    port = server.server_address[1]
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        src = SourceFileSpec(
            "flaky",
            "flaky_src.parquet",
            f"http://127.0.0.1:{port}/flaky_src.parquet",
            "r1",
            len(payload),
            payload_sha,
            "parquet",
        )
        res = fetch_source(
            src,
            tmp_path / "cache",
            offline=False,
            timeout_seconds=5.0,
            max_attempts=3,
            retry_backoff_seconds=0.0,
        )
        assert res.sha256 == payload_sha
        assert res.size_bytes == len(payload)
        assert counts["src"] == 3

        variant = VariantSpec(
            name="original",
            filename="flaky_rel.parquet",
            ordering=OrderingSpec("source", (), "nulls_last", "tie"),
            row_count=1,
            row_groups=1,
            size_bytes=len(payload),
            file_sha256=payload_sha,
            row_order_digest="b" * 64,
            row_multiset_digest="c" * 64,
            boundary_stats=BoundaryStats("k", 1, 1, 0, 1, 1.0, 1, 1.0),
            release_asset_url=f"http://127.0.0.1:{port}/flaky_rel.parquet",
        )
        rel_res = fetch_release_asset(
            variant,
            tmp_path / "rel" / "flaky_rel.parquet",
            offline=False,
            timeout_seconds=5.0,
            max_attempts=3,
            retry_backoff_seconds=0.0,
        )
        assert rel_res.sha256 == payload_sha
        assert rel_res.size_bytes == len(payload)
        assert counts["rel"] == 2
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)


def test_fetch_does_not_retry_permanent_http_404(tmp_path: Path) -> None:
    import http.server
    import threading

    requests = 0

    class _NotFoundHandler(http.server.BaseHTTPRequestHandler):
        def do_GET(self) -> None:  # noqa: N802
            nonlocal requests
            requests += 1
            self.send_response(404)
            self.end_headers()

        def log_message(self, format: str, *args) -> None:  # noqa: A002
            return

    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _NotFoundHandler)
    port = server.server_address[1]
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        src = SourceFileSpec(
            "missing",
            "missing.parquet",
            f"http://127.0.0.1:{port}/missing.parquet",
            "r1",
            100,
            "a" * 64,
            "parquet",
        )
        with pytest.raises(SourceUnavailableError) as exc_info:
            fetch_source(
                src,
                tmp_path / "cache",
                offline=False,
                timeout_seconds=5.0,
                max_attempts=3,
                retry_backoff_seconds=0.0,
            )
        assert requests == 1
        assert exc_info.value.details["status_code"] == 404
        assert exc_info.value.details["attempts"] == 1
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)
