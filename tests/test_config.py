"""Tests for zero-dependency JSON configuration loading (CLI > JSON config > defaults)."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from ltseq_datasets import (
    DEFAULT_CONFIG_FILENAME,
    DEFAULT_MEM_LIMIT,
    ManifestError,
    default_cache_dir,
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

    bad_utf8 = tmp_path / "non_utf8.json"
    bad_utf8.write_bytes(b"\xff\xfe\x00\x01")
    with pytest.raises(ManifestError, match="Failed to parse JSON"):
        parse_config_file(bad_utf8)


def test_load_config_precedence_cli_over_json_config_over_defaults(tmp_path: Path) -> None:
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

    cfg = load_config(
        config_file=cfg_path,
        cli_overrides={"offline": False, "mem_limit": "12GB"},
    )
    assert cfg.config_file_used == cfg_path.resolve()
    assert cfg.cache_dir == Path("/from/json")
    assert cfg.mem_limit == "12GB"
    assert cfg.offline is False
    assert cfg.prefer_release is False
    assert cfg.verify_mode == "sha256"
    assert cfg.should_skip_build("any_ds", "C") is True
    assert cfg.should_skip_build("nyc_tlc_fhvhv_2025_h1", "D") is True
    assert cfg.should_skip_build("nyc_tlc_yellow_2025", "B") is False
    assert cfg.resolve_local_file("nyc_tlc_fhvhv_2025_h1", "large", "original") == Path(
        "/from/json/orig.parquet"
    )
    assert cfg.local_file_overrides_for_profile("nyc_tlc_fhvhv_2025_h1", "large") == {
        "original": Path("/from/json/orig.parquet"),
        "ordered": Path("/from/json/ord.parquet"),
    }


def test_environment_variables_are_ignored(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    fake_home = tmp_path / "home"
    fake_home.mkdir()
    monkeypatch.setenv("HOME", str(fake_home))
    monkeypatch.setattr(Path, "home", lambda: fake_home)

    env_cfg = tmp_path / "env_config.json"
    env_cfg.write_text(json.dumps({"offline": True, "mem_limit": "1GB"}), encoding="utf-8")

    monkeypatch.setenv("LTSEQ_DATASETS_CONFIG", str(env_cfg))
    monkeypatch.setenv("LTSEQ_DATASETS_CACHE_DIR", "/should/be/ignored")
    monkeypatch.setenv("LTSEQ_DATASETS_OFFLINE", "1")
    monkeypatch.setenv("LTSEQ_DATASETS_SKIP_BUILD", "1")
    monkeypatch.setenv("LTSEQ_DATASETS_SKIP_BUILD_TIERS", "")
    monkeypatch.setenv("LTSEQ_DATASETS_SKIP_BUILD_DATASETS", "")
    monkeypatch.setenv("LTSEQ_DATASETS_PREFER_RELEASE", "0")
    monkeypatch.setenv("LTSEQ_DATASETS_VERIFY_MODE", "sha256")
    monkeypatch.setenv("LTSEQ_DATASETS_MEM_LIMIT", "")
    monkeypatch.setenv(
        "LTSEQ_DATASETS_LOCAL_FILE_NYC_TLC_FHVHV_2025_H1__LARGE__ORDERED",
        "/should/be/ignored.parquet",
    )
    monkeypatch.setenv("XDG_CACHE_HOME", "/should/be/ignored/xdg-cache")
    monkeypatch.setenv("XDG_CONFIG_HOME", "/should/be/ignored/xdg-config")

    # Without a config file, all env vars are ignored and built-in defaults apply.
    cfg_default = load_config(catalog_root=tmp_path / "empty_catalog")
    assert cfg_default.config_file_used is None
    assert cfg_default.cache_dir == fake_home / ".cache" / "ltseq-benchmark-datasets"
    assert default_cache_dir() == fake_home / ".cache" / "ltseq-benchmark-datasets"
    assert cfg_default.offline is False
    assert cfg_default.skip_build is False
    assert cfg_default.prefer_release is True
    assert cfg_default.verify_mode == "full"
    assert cfg_default.mem_limit == DEFAULT_MEM_LIMIT
    assert cfg_default.local_files == {}

    # With a JSON config file, env vars cannot override or clear its values.
    file_cfg = tmp_path / "real.json"
    file_cfg.write_text(
        json.dumps(
            {
                "cache_dir": "/from/file",
                "offline": False,
                "skip_build_tiers": ["C"],
                "skip_build_datasets": ["foo"],
                "mem_limit": "8GB",
            }
        ),
        encoding="utf-8",
    )
    cfg = load_config(config_file=file_cfg)
    assert cfg.cache_dir == Path("/from/file")
    assert cfg.offline is False
    assert cfg.skip_build is False
    assert cfg.skip_build_tiers == frozenset({"C"})
    assert cfg.skip_build_datasets == frozenset({"foo"})
    assert cfg.prefer_release is True
    assert cfg.verify_mode == "full"
    assert cfg.mem_limit == "8GB"
    assert cfg.local_files == {}


def test_config_discovery_ignores_cwd_and_supports_catalog_root_and_home_config(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    fake_home = tmp_path / "home"
    fake_home.mkdir()
    monkeypatch.setenv("HOME", str(fake_home))
    monkeypatch.setattr(Path, "home", lambda: fake_home)

    cwd_dir = tmp_path / "cwd"
    cwd_dir.mkdir()
    (cwd_dir / ".env").write_text("NOT VALID=1\n", encoding="utf-8")
    (cwd_dir / DEFAULT_CONFIG_FILENAME).write_text(json.dumps({"offline": True}), encoding="utf-8")
    monkeypatch.chdir(cwd_dir)

    catalog_root = tmp_path / "catalog"
    catalog_root.mkdir()
    home_cfg = fake_home / ".config" / "ltseq-benchmark-datasets" / "config.json"
    home_cfg.parent.mkdir(parents=True)
    home_cfg.write_text(json.dumps({"verify_mode": "sha256"}), encoding="utf-8")

    # CWD files are ignored; ~/.config/ltseq-benchmark-datasets/config.json is discovered.
    cfg_home = load_config(catalog_root=catalog_root)
    assert cfg_home.config_file_used == home_cfg.resolve()
    assert cfg_home.offline is False
    assert cfg_home.verify_mode == "sha256"

    # catalog_root/ltseq-datasets.config.json takes precedence over ~/.config.
    cat_cfg = catalog_root / DEFAULT_CONFIG_FILENAME
    cat_cfg.write_text(json.dumps({"mem_limit": "6GB"}), encoding="utf-8")
    cfg_cat = load_config(catalog_root=catalog_root)
    assert cfg_cat.config_file_used == cat_cfg.resolve()
    assert cfg_cat.mem_limit == "6GB"
    assert cfg_cat.verify_mode == "full"

    # Explicit config_file overrides default discovery.
    custom = tmp_path / "override.json"
    custom.write_text(json.dumps({"prefer_release": False}), encoding="utf-8")
    cfg_exp = load_config(catalog_root=catalog_root, config_file=custom)
    assert cfg_exp.config_file_used == custom.resolve()
    assert cfg_exp.prefer_release is False

    # Missing explicit config_file raises ManifestError.
    with pytest.raises(ManifestError):
        load_config(config_file=tmp_path / "does_not_exist.json")


def test_relative_paths_resolve_from_config_file_dir_while_cli_stays_cwd_relative(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    fake_home = tmp_path / "home"
    fake_home.mkdir()
    monkeypatch.setenv("HOME", str(fake_home))
    monkeypatch.setattr(Path, "home", lambda: fake_home)

    cfg_dir = tmp_path / "project" / "configs"
    cfg_dir.mkdir(parents=True)
    cfg_path = cfg_dir / DEFAULT_CONFIG_FILENAME
    cfg_path.write_text(
        json.dumps(
            {
                "cache_dir": "../local_cache",
                "local_files": {
                    "nyc_tlc_fhvhv_2025_h1": {
                        "large": {
                            "original": "./data/orig.parquet",
                            "ordered": "/abs/ord.parquet",
                        }
                    },
                    "nyc_tlc_yellow_2023": {
                        "small": {
                            "original": "~/yellow/orig.parquet",
                        }
                    },
                },
            }
        ),
        encoding="utf-8",
    )

    other_cwd = tmp_path / "elsewhere"
    other_cwd.mkdir()
    monkeypatch.chdir(other_cwd)

    cfg = load_config(config_file=cfg_path)
    assert cfg.cache_dir == (cfg_dir / "../local_cache").resolve()
    assert (
        cfg.resolve_local_file("nyc_tlc_fhvhv_2025_h1", "large", "original")
        == (cfg_dir / "./data/orig.parquet").resolve()
    )
    assert cfg.resolve_local_file("nyc_tlc_fhvhv_2025_h1", "large", "ordered") == Path(
        "/abs/ord.parquet"
    )
    assert cfg.resolve_local_file("nyc_tlc_yellow_2023", "small", "original") == (
        fake_home / "yellow" / "orig.parquet"
    )

    # CLI cache_dir override stays relative to CWD, not the config file directory.
    cfg_cli = load_config(config_file=cfg_path, cli_overrides={"cache_dir": "rel_cli_cache"})
    assert cfg_cli.cache_dir == Path("rel_cli_cache")
    assert not cfg_cli.cache_dir.is_absolute()


def test_default_mem_limit_fallback_and_duckdb_ceiling_cap(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import duckdb

    from ltseq_datasets import hashing

    null_cfg = tmp_path / "null_mem.json"
    null_cfg.write_text(json.dumps({"mem_limit": None}), encoding="utf-8")
    cfg = load_config(config_file=null_cfg)
    assert cfg.mem_limit == DEFAULT_MEM_LIMIT == "4GB"

    captured: list[dict[str, str]] = []
    real_connect = duckdb.connect

    def _capture_connect(database: str = ":memory:", **kwargs):
        captured.append(dict(kwargs.get("config") or {}))
        return real_connect(database, **kwargs)

    monkeypatch.setattr(duckdb, "connect", _capture_connect)

    # On large hosts, default mem_limit caps at 4096MB.
    monkeypatch.setattr(hashing, "memory_ceiling_bytes", lambda: 64 * 1024**3)
    con1 = hashing.open_duckdb_spill_con()
    con1.close()
    assert captured[-1]["memory_limit"] == "4096MB"

    # On small containers, 60% of ceiling wins over 4096MB.
    monkeypatch.setattr(hashing, "memory_ceiling_bytes", lambda: 2 * 1024**3)
    con2 = hashing.open_duckdb_spill_con()
    con2.close()
    assert captured[-1]["memory_limit"] == f"{int(2 * 1024**3 * 0.6 / (1024**2))}MB"

    # Explicit mem_limit overrides both cap and ceiling.
    con3 = hashing.open_duckdb_spill_con(mem_limit="8GB")
    con3.close()
    assert captured[-1]["memory_limit"] == "8GB"
