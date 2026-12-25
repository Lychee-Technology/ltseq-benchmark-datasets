"""Tests for zero-dependency .env and environment-variable configuration loading."""

from __future__ import annotations

from pathlib import Path

import pytest

from ltseq_datasets import ManifestError, load_config
from ltseq_datasets.config import parse_dotenv_file


def test_parse_dotenv_supports_comments_quotes_and_export(tmp_path: Path) -> None:
    env_file = tmp_path / ".env"
    env_file.write_text(
        """
        # Leading comment
        LTSEQ_DATASETS_CACHE_DIR=/data/cache # inline comment
        export LTSEQ_DATASETS_SKIP_BUILD_TIERS="C, d"
        LTSEQ_DATASETS_VERIFY_MODE='sha256'
        LTSEQ_DATASETS_MEM_LIMIT="8GB"
        """,
        encoding="utf-8",
    )
    parsed = parse_dotenv_file(env_file)
    assert parsed == {
        "LTSEQ_DATASETS_CACHE_DIR": "/data/cache",
        "LTSEQ_DATASETS_SKIP_BUILD_TIERS": "C, d",
        "LTSEQ_DATASETS_VERIFY_MODE": "sha256",
        "LTSEQ_DATASETS_MEM_LIMIT": "8GB",
    }


def test_parse_dotenv_rejects_invalid_lines(tmp_path: Path) -> None:
    bad = tmp_path / ".env"
    bad.write_text("NOT_A_PAIR\n", encoding="utf-8")
    with pytest.raises(ManifestError):
        parse_dotenv_file(bad)


def test_load_config_precedence_cli_over_env_over_dotenv(tmp_path: Path) -> None:
    env_file = tmp_path / ".env"
    env_file.write_text(
        "\n".join(
            [
                "LTSEQ_DATASETS_CACHE_DIR=/from/dotenv",
                "LTSEQ_DATASETS_SKIP_BUILD=0",
                "LTSEQ_DATASETS_SKIP_BUILD_TIERS=C",
                "LTSEQ_DATASETS_SKIP_BUILD_DATASETS=nyc_tlc_fhvhv_2025_h1",
                "LTSEQ_DATASETS_PREFER_RELEASE=0",
                "LTSEQ_DATASETS_VERIFY_MODE=sha256",
                "LTSEQ_DATASETS_OFFLINE=1",
                "LTSEQ_DATASETS_MEM_LIMIT=4GB",
                "LTSEQ_DATASETS_LOCAL_FILE_NYC_TLC_FHVHV_2025_H1__LARGE__ORDERED=/mnt/ssd/fhvhv.parquet",
            ]
        )
        + "\n",
        encoding="utf-8",
    )

    environ = {
        "LTSEQ_DATASETS_CACHE_DIR": "/from/environ",
        "LTSEQ_DATASETS_MEM_LIMIT": "12GB",
    }
    cfg = load_config(
        env_file=env_file,
        environ=environ,
        cli_overrides={"offline": False},
    )
    assert cfg.env_file_used == env_file.resolve()
    assert cfg.cache_dir == Path("/from/environ")
    assert cfg.mem_limit == "12GB"
    assert cfg.offline is False
    assert cfg.prefer_release is False
    assert cfg.verify_mode == "sha256"
    assert cfg.should_skip_build("any_ds", "C") is True
    assert cfg.should_skip_build("nyc_tlc_fhvhv_2025_h1", "D") is True
    assert cfg.should_skip_build("nyc_tlc_yellow_2025", "B") is False
    assert cfg.resolve_local_file("nyc_tlc_fhvhv_2025_h1", "large", "ordered") == Path(
        "/mnt/ssd/fhvhv.parquet"
    )
    assert cfg.local_file_overrides_for_profile("nyc_tlc_fhvhv_2025_h1", "large") == {
        "ordered": Path("/mnt/ssd/fhvhv.parquet")
    }


def test_load_config_validates_tiers_verify_mode_and_local_file_keys(tmp_path: Path) -> None:
    with pytest.raises(ManifestError):
        load_config(environ={"LTSEQ_DATASETS_SKIP_BUILD_TIERS": "Z"})

    with pytest.raises(ManifestError):
        load_config(environ={"LTSEQ_DATASETS_VERIFY_MODE": "fast"})

    with pytest.raises(ManifestError):
        load_config(environ={"LTSEQ_DATASETS_LOCAL_FILE_BAD_KEY": "/tmp/a.parquet"})

    with pytest.raises(ManifestError):
        load_config(env_file=tmp_path / "does_not_exist.env", environ={})


def test_parse_dotenv_decodes_escapes_in_single_pass(tmp_path: Path) -> None:
    env_file = tmp_path / ".env"
    env_file.write_text(
        "\n".join(
            [
                r'WIN_PATH="C:\\new\\tmp"',
                r'MIXED="a\tb\nc\"d\\"',
                r"SINGLE='C:\\new\\tmp'",
                r'UNKNOWN="keep\q"',
            ]
        )
        + "\n",
        encoding="utf-8",
    )
    parsed = parse_dotenv_file(env_file)
    assert parsed["WIN_PATH"] == r"C:\new\tmp"
    assert parsed["MIXED"] == 'a\tb\nc"d\\'
    assert parsed["SINGLE"] == r"C:\\new\\tmp"
    assert parsed["UNKNOWN"] == r"keep\q"
