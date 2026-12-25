"""Command-line interface for the LTSeq benchmark dataset catalog."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any

from ltseq_datasets.config import CatalogConfig, load_config
from ltseq_datasets.errors import DatasetCatalogError, ManifestError
from ltseq_datasets.fetch import fetch_source
from ltseq_datasets.hashing import canonical_manifest_digest
from ltseq_datasets.manifest import (
    export_release_bundle,
    find_catalog_root,
    list_snapshots,
    load_snapshot,
    resolve_manifest,
    validate_catalog,
    validate_config_against_catalog,
)
from ltseq_datasets.prepare import prepare_profile, verify_profile

DEFAULT_SNAPSHOT = "v0.1.0"


def _emit(data: Any, *, as_json: bool) -> None:
    if as_json:
        print(json.dumps(data, indent=2, sort_keys=True))
    elif isinstance(data, str):
        print(data)
    else:
        print(json.dumps(data, indent=2, sort_keys=True))


def _resolve_root(arg: str | None) -> Path:
    return Path(arg).resolve() if arg else find_catalog_root()


def _cmd_list(args: argparse.Namespace) -> int:
    root = _resolve_root(args.catalog_root)
    snapshots = [args.snapshot] if args.snapshot else list_snapshots(root)
    payload: list[dict[str, Any]] = []
    for snap_id in snapshots:
        index, snap_digest = load_snapshot(root / "manifests" / "snapshots" / snap_id)
        payload.append(
            {
                "snapshot_id": index.snapshot_id,
                "snapshot_digest": snap_digest,
                "created_at": index.created_at,
                "datasets": [
                    {
                        "dataset_id": e.dataset_id,
                        "manifest_file": e.manifest_file,
                        "manifest_digest": e.manifest_digest,
                    }
                    for e in index.datasets
                ],
            }
        )
    if args.json:
        _emit({"status": "ok", "snapshots": payload}, as_json=True)
    else:
        for snap in payload:
            print(f"{snap['snapshot_id']} (snapshot_digest={snap['snapshot_digest'][:16]}...)")
            for ds in snap["datasets"]:
                print(f"  - {ds['dataset_id']} (manifest_digest={ds['manifest_digest']})")
    return 0


def _load_cli_config(args: argparse.Namespace, root: Path) -> CatalogConfig:
    config_file = Path(args.config) if getattr(args, "config", None) else None
    overrides: dict[str, Any] = {
        "cache_dir": getattr(args, "cache_dir", None),
        "offline": True if getattr(args, "offline", False) else None,
        "skip_build": True if getattr(args, "skip_build", False) else None,
        "verify_mode": getattr(args, "verify_mode", None),
        "mem_limit": getattr(args, "mem_limit", None),
    }
    return load_config(catalog_root=root, config_file=config_file, cli_overrides=overrides)


def _cmd_inspect(args: argparse.Namespace) -> int:
    root = _resolve_root(args.catalog_root)
    manifest, digest, path = resolve_manifest(
        root,
        args.snapshot,
        args.dataset_id,
        expected_manifest_digest=args.expected_manifest_digest,
    )
    info: dict[str, Any] = {
        "status": "ok",
        "snapshot_id": manifest.snapshot_id,
        "dataset_id": manifest.dataset_id,
        "title": manifest.title,
        "category": manifest.category,
        "manifest_path": str(path),
        "manifest_digest": digest,
        "license_name": manifest.provenance.license_name,
        "terms_url": manifest.provenance.terms_url,
        "sources": [
            {
                "source_id": s.source_id,
                "url": s.url,
                "size_bytes": s.size_bytes,
                "sha256": s.sha256,
            }
            for s in manifest.sources
        ],
        "profiles": {
            pname: {
                "tier": p.tier,
                "distribution": p.distribution,
                "selection": p.selection.strategy,
                "row_group_size": p.row_group_size,
                "variants": {
                    vname: {
                        "release_asset_url": v.release_asset_url,
                        "row_count": v.row_count,
                        "row_groups": v.row_groups,
                        "size_bytes": v.size_bytes,
                        "file_sha256": v.file_sha256,
                        "row_order_digest": v.row_order_digest,
                        "row_multiset_digest": v.row_multiset_digest,
                        "boundary_stats": v.boundary_stats.to_dict(),
                    }
                    for vname, v in p.variants.items()
                },
            }
            for pname, p in manifest.profiles.items()
        },
    }
    if manifest.anonymization is not None:
        info["anonymization"] = manifest.anonymization.to_dict()
    _emit(info, as_json=True)
    return 0


def _cmd_digest(args: argparse.Namespace) -> int:
    path = Path(args.manifest_path)
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ManifestError(
            f"Failed to parse manifest JSON {path}: {exc}",
            details={"path": str(path)},
        ) from exc
    print(canonical_manifest_digest(raw))
    return 0


def _cmd_fetch(args: argparse.Namespace) -> int:
    root = _resolve_root(args.catalog_root)
    cfg = _load_cli_config(args, root)
    manifest, digest, _ = resolve_manifest(
        root,
        args.snapshot,
        args.dataset_id,
        expected_manifest_digest=args.expected_manifest_digest,
    )
    results = [
        fetch_source(src, cfg.cache_dir, offline=cfg.offline).to_dict() for src in manifest.sources
    ]
    _emit(
        {
            "status": "ok",
            "suppress_comparison": False,
            "reason_code": None,
            "catalog": {
                "snapshot_id": manifest.snapshot_id,
                "dataset_id": manifest.dataset_id,
                "manifest_digest": digest,
            },
            "offline": cfg.offline,
            "sources": results,
        },
        as_json=True,
    )
    return 0


def _cmd_prepare(args: argparse.Namespace) -> int:
    root = _resolve_root(args.catalog_root)
    cfg = _load_cli_config(args, root)
    validate_config_against_catalog(root, cfg)
    manifest, digest, _ = resolve_manifest(
        root,
        args.snapshot,
        args.dataset_id,
        expected_manifest_digest=args.expected_manifest_digest,
    )
    profile = manifest.profiles.get(args.profile)
    tier = profile.tier if profile is not None else "D"
    rebuild_from_source = bool(args.rebuild_from_source)
    if args.skip_build and rebuild_from_source:
        raise ManifestError(
            "--skip-build and --rebuild-from-source cannot be used together",
            details={"skip_build": True, "rebuild_from_source": True},
        )
    if rebuild_from_source:
        skip_build = False
        local_overrides: dict[str, Path] = {}
    else:
        skip_build = cfg.should_skip_build(manifest.dataset_id, tier)
        local_overrides = cfg.local_file_overrides_for_profile(manifest.dataset_id, args.profile)
    report = prepare_profile(
        manifest,
        digest,
        args.profile,
        cfg.cache_dir,
        offline=cfg.offline,
        skip_build=skip_build,
        prefer_release=cfg.prefer_release,
        rebuild_from_source=rebuild_from_source,
        verify_mode=cfg.verify_mode,
        local_file_overrides=local_overrides,
        mem_limit=cfg.mem_limit,
    )
    _emit(report, as_json=True)
    return 0


def _cmd_verify(args: argparse.Namespace) -> int:
    root = _resolve_root(args.catalog_root)
    cfg = _load_cli_config(args, root)
    validate_config_against_catalog(root, cfg)
    manifest, digest, _ = resolve_manifest(
        root,
        args.snapshot,
        args.dataset_id,
        expected_manifest_digest=args.expected_manifest_digest,
    )
    local_overrides = cfg.local_file_overrides_for_profile(manifest.dataset_id, args.profile)
    report = verify_profile(
        manifest,
        digest,
        args.profile,
        cfg.cache_dir,
        verify_mode=cfg.verify_mode,
        local_file_overrides=local_overrides,
        mem_limit=cfg.mem_limit,
    )
    _emit(report, as_json=True)
    return 0


def _cmd_check_catalog(args: argparse.Namespace) -> int:
    root = _resolve_root(args.catalog_root)
    result = validate_catalog(root)
    if args.json:
        _emit(result, as_json=True)
    else:
        print(f"Catalog OK: {result['snapshot_count']} snapshot(s) validated under {root}")
        for snap in result["snapshots"]:
            for ds in snap["datasets"]:
                print(
                    f"  {snap['snapshot_id']}/{ds['dataset_id']} "
                    f"profiles={ds['profiles']} digest={ds['manifest_digest'][:16]}..."
                )
    return 0


def _cmd_export_release_metadata(args: argparse.Namespace) -> int:
    root = _resolve_root(args.catalog_root)
    cfg = _load_cli_config(args, root)
    result = export_release_bundle(
        root,
        args.snapshot,
        Path(args.out),
        cache_dir=cfg.cache_dir if args.include_assets else None,
        include_assets=bool(args.include_assets),
    )
    if args.json:
        _emit(result, as_json=True)
    else:
        label = (
            "release bundle (metadata + release_asset Parquet)"
            if args.include_assets
            else "metadata-only release bundle"
        )
        print(f"Exported {label} for {result['snapshot_id']} to {result['out_dir']}")
        for f in result["files"]:
            print(f"  {f['sha256']}  {f['filename']} ({f['size_bytes']} bytes)")
        if result.get("skipped_rebuild_only"):
            print("Skipped rebuild_only variants:")
            for item in result["skipped_rebuild_only"]:
                print(f"  - {item}")
    return 0


def _add_common_dataset_args(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("dataset_id", help="Dataset identifier (e.g. nyc_tlc_yellow_2023)")
    parser.add_argument(
        "--snapshot", default=DEFAULT_SNAPSHOT, help=f"Snapshot ID (default: {DEFAULT_SNAPSHOT})"
    )
    parser.add_argument("--cache-dir", default=None, help="Cache directory outside Git")
    parser.add_argument("--catalog-root", default=None, help="Catalog repository root")
    parser.add_argument(
        "--config",
        default=None,
        help="Path to a JSON configuration file (overrides default discovery)",
    )
    parser.add_argument(
        "--expected-manifest-digest",
        default=None,
        help="Pin canonical SHA-256 manifest digest; reject mismatches",
    )
    parser.add_argument("--json", action="store_true", help="Emit structured JSON output")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="ltseq-datasets",
        description="Manage versioned public benchmark datasets for LTSeq.",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    p_list = sub.add_parser("list", help="List snapshots and datasets")
    p_list.add_argument("--snapshot", default=None)
    p_list.add_argument("--catalog-root", default=None)
    p_list.add_argument("--json", action="store_true")
    p_list.set_defaults(func=_cmd_list)

    p_inspect = sub.add_parser("inspect", help="Inspect a dataset manifest")
    _add_common_dataset_args(p_inspect)
    p_inspect.set_defaults(func=_cmd_inspect)

    p_digest = sub.add_parser("digest", help="Print canonical SHA-256 digest of a manifest JSON")
    p_digest.add_argument("manifest_path")
    p_digest.set_defaults(func=_cmd_digest)

    p_fetch = sub.add_parser("fetch", help="Fetch and verify raw upstream source files")
    _add_common_dataset_args(p_fetch)
    p_fetch.add_argument("--offline", action="store_true")
    p_fetch.set_defaults(func=_cmd_fetch)

    p_prep = sub.add_parser(
        "prepare", help="Prepare and verify a dataset profile from cache/release/source"
    )
    _add_common_dataset_args(p_prep)
    p_prep.add_argument("--profile", required=True, help="Profile name (e.g. small, large)")
    p_prep.add_argument("--offline", action="store_true")
    p_prep.add_argument(
        "--skip-build",
        action="store_true",
        help="Require cached/override prepared Parquet files; never download or rebuild",
    )
    p_prep.add_argument(
        "--rebuild-from-source",
        action="store_true",
        help="Bypass GitHub Release assets and rebuild from upstream raw sources",
    )
    p_prep.add_argument(
        "--verify-mode",
        choices=("full", "sha256"),
        default=None,
        help="Cached replay verification mode (default: full or JSON config verify_mode)",
    )
    p_prep.add_argument(
        "--mem-limit",
        default=None,
        metavar="SIZE",
        help="Override DuckDB memory_limit (e.g. '8GB'); defaults to 60%% of host/cgroup ceiling",
    )
    p_prep.set_defaults(func=_cmd_prepare)

    p_mat = sub.add_parser(
        "materialize", help="Fetch (release or source), prepare, and verify a dataset profile"
    )
    _add_common_dataset_args(p_mat)
    p_mat.add_argument("--profile", required=True, help="Profile name (e.g. small, large)")
    p_mat.add_argument("--offline", action="store_true")
    p_mat.add_argument(
        "--skip-build",
        action="store_true",
        help="Require cached/override prepared Parquet files; never download or rebuild",
    )
    p_mat.add_argument(
        "--rebuild-from-source",
        action="store_true",
        help="Bypass GitHub Release assets and rebuild from upstream raw sources",
    )
    p_mat.add_argument(
        "--verify-mode",
        choices=("full", "sha256"),
        default=None,
        help="Cached replay verification mode (default: full or JSON config verify_mode)",
    )
    p_mat.add_argument(
        "--mem-limit",
        default=None,
        metavar="SIZE",
        help="Override DuckDB memory_limit (e.g. '8GB'); defaults to 60%% of host/cgroup ceiling",
    )
    p_mat.set_defaults(func=_cmd_prepare)

    p_ver = sub.add_parser("verify", help="Verify cached prepared variants for a profile")
    _add_common_dataset_args(p_ver)
    p_ver.add_argument("--profile", required=True, help="Profile name (e.g. small, large)")
    p_ver.add_argument(
        "--verify-mode",
        choices=("full", "sha256"),
        default=None,
        help="Verification mode (default: full or JSON config verify_mode)",
    )
    p_ver.add_argument(
        "--mem-limit",
        default=None,
        metavar="SIZE",
        help="Override DuckDB memory_limit (e.g. '8GB'); defaults to 60%% of host/cgroup ceiling",
    )
    p_ver.set_defaults(func=_cmd_verify)

    p_chk = sub.add_parser(
        "check-catalog", help="Validate all snapshot indices and manifests offline"
    )
    p_chk.add_argument("--catalog-root", default=None)
    p_chk.add_argument("--json", action="store_true")
    p_chk.set_defaults(func=_cmd_check_catalog)

    p_exp = sub.add_parser(
        "export-release-metadata",
        help="Export GitHub Release metadata (and optionally verified release_asset Parquet files)",
    )
    p_exp.add_argument(
        "--snapshot", default=DEFAULT_SNAPSHOT, help=f"Snapshot ID (default: {DEFAULT_SNAPSHOT})"
    )
    p_exp.add_argument("--out", required=True, help="Output directory for release assets")
    p_exp.add_argument("--cache-dir", default=None, help="Cache directory containing built assets")
    p_exp.add_argument(
        "--config",
        default=None,
        help="Path to a JSON configuration file (overrides default discovery)",
    )
    p_exp.add_argument(
        "--include-assets",
        action="store_true",
        help="Verify and copy release_asset Parquet files (< 2 GiB each); skip rebuild_only profiles",
    )
    p_exp.add_argument("--catalog-root", default=None)
    p_exp.add_argument("--json", action="store_true")
    p_exp.set_defaults(func=_cmd_export_release_metadata)

    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    as_json = bool(getattr(args, "json", False))
    try:
        return int(args.func(args))
    except DatasetCatalogError as exc:
        if as_json:
            print(json.dumps(exc.to_dict(), indent=2, sort_keys=True))
        else:
            print(f"ERROR [{exc.reason_code.value}]: {exc}", file=sys.stderr)
        return 2
    except Exception as exc:
        if as_json:
            print(
                json.dumps(
                    {
                        "status": "error",
                        "suppress_comparison": True,
                        "reason_code": "INTERNAL_ERROR",
                        "message": str(exc),
                        "details": {},
                    },
                    indent=2,
                    sort_keys=True,
                )
            )
        else:
            print(f"INTERNAL ERROR: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
