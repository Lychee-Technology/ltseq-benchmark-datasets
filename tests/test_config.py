"""Tests for zero-dependency JSON config and environment-variable override loading."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from ltseq_datasets import (
    DEFAULT_CONFIG_FILENAME,
    ManifestError,
    load_config,
    parse_config_file,
)


def test_parse_config_file_valid_and_normalizes_keys(tmp_path: Path) -> None:
    cfg_path = tmp_path / DEFAULT_CONFIG_FILENAME
    cfg_path.write_text(
        json.dumps(
            {
                "cache_dir": "/data/cache",
                "offline": True,
                "skip_build": False,
                "skip_build_tiers": ["c", "D"],
                "skip_build_datasets": ["NYC_TLC_FHVHV_2025_H1"],
                "prefer_release": False,
                "verify_mode": "SHA256",
                "mem_limit": "8GB",
                "local_files": {
                    "NYC_TLC_FHVHV_2025_H1": {
                        "LARGE": {
                            "ORIGINAL": "/mnt/ssd/orig.parquet",
                            "ORDERED": "/mnt/ssd/ord.parquet",
                        }
                    }
                },
            }
        ),
        encoding="utf-8",
    )
    parsed = parse_config_file(cfg_path)
    assert parsed["cache_dir"] == Path("/data/cache")
    assert parsed["offline"] is True
    assert parsed["skip_build"] is False
    assert parsed["skip_build_tiers"] == frozenset({"C", "D"})
    assert parsed["skip_build_datasets"] == frozenset({"nyc_tlc_fhvhv_2025_h1"})
    assert parsed["prefer_release"] is False
    assert parsed["verify_mode"] == "sha256"
    assert parsed["mem_limit"] == "8GB"
    assert parsed["local_files"] == {
        ("nyc_tlc_fhvhv_2025_h1", "large", "original"): Path("/mnt/ssd/orig.parquet"),
        ("nyc_tlc_fhvhv_2025_h1", "large", "ordered"): Path("/mnt/ssd/ord.parquet"),
    }


def test_parse_config_file_rejects_invalid_json_unknown_keys_and_bad_types(
    tmp_path: Path,
) -> None:
    bad_json = tmp_path / "bad.json"
    bad_json.write_text("{not valid json", encoding="utf-8")
    with pytest.raises(ManifestError, match="Failed to parse JSON"):
        parse_config_file(bad_json)

    non_obj = tmp_path / "list.json"
    non_obj.write_text('["a", "b"]', encoding="utf-8")
    with pytest.raises(ManifestError, match="top-level object"):
        parse_config_file(non_obj)

    unknown = tmp_path / "unknown.json"
    unknown.write_text(json.dumps({"typo_key": True}), encoding="utf-8")
    with pytest.raises(ManifestError, match="Unknown field"):
        parse_config_file(unknown)

    bad_bool = tmp_path / "bool.json"
    bad_bool.write_text(json.dumps({"offline": "true"}), encoding="utf-8")
    with pytest.raises(ManifestError, match="must be a boolean"):
        parse_config_file(bad_bool)

    bad_tier = tmp_path / "tier.json"
    bad_tier.write_text(json.dumps({"skip_build_tiers": ["Z"]}), encoding="utf-8")
    with pytest.raises(ManifestError, match="Invalid tier"):
        parse_config_file(bad_tier)

    bad_mode = tmp_path / "mode.json"
    bad_mode.write_text(json.dumps({"verify_mode": "fast"}), encoding="utf-8")
    with pytest.raises(ManifestError, match="Invalid verify_mode"):
        parse_config_file(bad_mode)

    bad_local = tmp_path / "local.json"
    bad_local.write_text(json.dumps({"local_files": {"ds": {"large": "bad"}}}), encoding="utf-8")
    with pytest.raises(ManifestError, match="must be an object"):
        parse_config_file(bad_local)

    with pytest.raises(ManifestError, match="not found"):
        parse_config_file(tmp_path / "missing.json")


def test_load_config_precedence_cli_over_env_over_json_config(tmp_path: Path) -> None:
    cfg_path = tmp_path / "custom.json"
    cfg_path.write_text(
        json.dumps(
            {
                "cache_dir": "/from/json",
                "offline": True,
                "skip_build": False,
                "skip_build_tiers": ["C"],
                "skip_build_datasets": ["nyc_tlc_fhvhv_2025_h1"],
                "prefer_release": False,
                "verify_mode": "sha256",
                "mem_limit": "4GB",
                "local_files": {
                    "nyc_tlc_fhvhv_2025_h1": {
                        "large": {
                            "original": "/from/json/orig.parquet",
                            "ordered": "/from/json/ord.parquet",
                        }
                    }
                },
            }
        ),
        encoding="utf-8",
    )

    environ = {
        "LTSEQ_DATASETS_CACHE_DIR": "/from/environ",
        "LTSEQ_DATASETS_MEM_LIMIT": "12GB",
        "LTSEQ_DATASETS_LOCAL_FILE_NYC_TLC_FHVHV_2025_H1__LARGE__ORDERED": "/from/env/ord.parquet",
        "LTSEQ_DATASETS_LOCAL_FILE_NYC_TLC_FHVHV_2025_H1__LARGE__ORIGINAL": "",
    }
    cfg = load_config(
        config_file=cfg_path,
        environ=environ,
        cli_overrides={"offline": False},
    )
    assert cfg.config_file_used == cfg_path.resolve()
    assert cfg.cache_dir == Path("/from/environ")
    assert cfg.mem_limit == "12GB"
    assert cfg.offline is False
    assert cfg.prefer_release is False
    assert cfg.verify_mode == "sha256"
    assert cfg.should_skip_build("any_ds", "C") is True
    assert cfg.should_skip_build("nyc_tlc_fhvhv_2025_h1", "D") is True
    assert cfg.should_skip_build("nyc_tlc_yellow_2025", "B") is False
    assert cfg.resolve_local_file("nyc_tlc_fhvhv_2025_h1", "large", "original") is None
    assert cfg.resolve_local_file("nyc_tlc_fhvhv_2025_h1", "large", "ordered") == Path(
        "/from/env/ord.parquet"
    )
    assert cfg.local_file_overrides_for_profile("nyc_tlc_fhvhv_2025_h1", "large") == {
        "ordered": Path("/from/env/ord.parquet")
    }


def test_env_can_clear_json_config_lists_and_mem_limit(tmp_path: Path) -> None:
    cfg_path = tmp_path / "cfg.json"
    cfg_path.write_text(
        json.dumps(
            {
                "skip_build_tiers": ["C", "D"],
                "skip_build_datasets": ["foo"],
                "mem_limit": "8GB",
            }
        ),
        encoding="utf-8",
    )
    cfg = load_config(
        config_file=cfg_path,
        environ={
            "LTSEQ_DATASETS_SKIP_BUILD_TIERS": "",
            "LTSEQ_DATASETS_SKIP_BUILD_DATASETS": "",
            "LTSEQ_DATASETS_MEM_LIMIT": "",
        },
    )
    assert cfg.skip_build_tiers == frozenset()
    assert cfg.skip_build_datasets == frozenset()
    assert cfg.mem_limit is None


def test_config_discovery_ignores_cwd_and_supports_catalog_root_and_xdg(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    cwd_dir = tmp_path / "cwd"
    cwd_dir.mkdir()
    (cwd_dir / ".env").write_text("NOT VALID=1\n", encoding="utf-8")
    (cwd_dir / DEFAULT_CONFIG_FILENAME).write_text(json.dumps({"offline": True}), encoding="utf-8")
    monkeypatch.chdir(cwd_dir)

    catalog_root = tmp_path / "catalog"
    catalog_root.mkdir()
    xdg_dir = tmp_path / "xdg"
    xdg_cfg = xdg_dir / "ltseq-benchmark-datasets" / "config.json"
    xdg_cfg.parent.mkdir(parents=True)
    xdg_cfg.write_text(json.dumps({"verify_mode": "sha256"}), encoding="utf-8")

    # CWD files are ignored; XDG config is discovered when catalog_root has none.
    cfg_xdg = load_config(catalog_root=catalog_root, environ={"XDG_CONFIG_HOME": str(xdg_dir)})
    assert cfg_xdg.config_file_used == xdg_cfg.resolve()
    assert cfg_xdg.offline is False
    assert cfg_xdg.verify_mode == "sha256"

    # catalog_root/ltseq-datasets.config.json takes precedence over XDG config.
    cat_cfg = catalog_root / DEFAULT_CONFIG_FILENAME
    cat_cfg.write_text(json.dumps({"mem_limit": "6GB"}), encoding="utf-8")
    cfg_cat = load_config(catalog_root=catalog_root, environ={"XDG_CONFIG_HOME": str(xdg_dir)})
    assert cfg_cat.config_file_used == cat_cfg.resolve()
    assert cfg_cat.mem_limit == "6GB"
    assert cfg_cat.verify_mode == "full"

    # LTSEQ_DATASETS_CONFIG overrides default discovery.
    custom = tmp_path / "override.json"
    custom.write_text(json.dumps({"prefer_release": False}), encoding="utf-8")
    cfg_env = load_config(
        catalog_root=catalog_root,
        environ={"XDG_CONFIG_HOME": str(xdg_dir), "LTSEQ_DATASETS_CONFIG": str(custom)},
    )
    assert cfg_env.config_file_used == custom.resolve()
    assert cfg_env.prefer_release is False


def test_load_config_validates_env_overrides_and_missing_config_file(tmp_path: Path) -> None:
    with pytest.raises(ManifestError):
        load_config(environ={"LTSEQ_DATASETS_SKIP_BUILD_TIERS": "Z"})

    with pytest.raises(ManifestError):
        load_config(environ={"LTSEQ_DATASETS_VERIFY_MODE": "fast"})

    with pytest.raises(ManifestError):
        load_config(environ={"LTSEQ_DATASETS_LOCAL_FILE_BAD_KEY": "/tmp/a.parquet"})

    with pytest.raises(ManifestError):
        load_config(config_file=tmp_path / "does_not_exist.json", environ={})

    with pytest.raises(ManifestError):
        load_config(environ={"LTSEQ_DATASETS_CONFIG": str(tmp_path / "missing.json")})
