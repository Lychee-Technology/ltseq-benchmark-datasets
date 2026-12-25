"""Zero-dependency JSON config and environment-variable override loader for ltseq-benchmark-datasets."""

from __future__ import annotations

import json
import os
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from ltseq_datasets.errors import ManifestError

DEFAULT_CONFIG_FILENAME = "ltseq-datasets.config.json"
VALID_TIERS = frozenset({"A", "B", "C", "D"})
VALID_VERIFY_MODES = frozenset({"full", "sha256"})
_LOCAL_FILE_PREFIX = "LTSEQ_DATASETS_LOCAL_FILE_"
_TRUE_VALUES = frozenset({"1", "true", "yes", "on"})
_FALSE_VALUES = frozenset({"0", "false", "no", "off", ""})
_CONFIG_KEYS = frozenset(
    {
        "cache_dir",
        "offline",
        "skip_build",
        "skip_build_tiers",
        "skip_build_datasets",
        "prefer_release",
        "verify_mode",
        "mem_limit",
        "local_files",
    }
)


def _parse_bool(raw: str, name: str) -> bool:
    norm = raw.strip().lower()
    if norm in _TRUE_VALUES:
        return True
    if norm in _FALSE_VALUES:
        return False
    raise ManifestError(
        f"Invalid boolean value {raw!r} for {name}; expected 1/0, true/false, yes/no, or on/off",
        details={"setting": name, "value": raw},
    )


def _parse_csv_set(raw: str | None, *, upper: bool = False, lower: bool = False) -> frozenset[str]:
    if not raw:
        return frozenset()
    items: set[str] = set()
    for part in raw.split(","):
        token = part.strip()
        if not token:
            continue
        if upper:
            token = token.upper()
        elif lower:
            token = token.lower()
        items.add(token)
    return frozenset(items)


def _require_bool_field(value: Any, name: str, path: Path) -> bool:
    if not isinstance(value, bool):
        raise ManifestError(
            f"Config field {name!r} in {path} must be a boolean",
            details={"config_file": str(path), "field": name, "value": value},
        )
    return value


def _require_optional_non_empty_str(value: Any, name: str, path: Path) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str) or not value.strip():
        raise ManifestError(
            f"Config field {name!r} in {path} must be a non-empty string or null",
            details={"config_file": str(path), "field": name, "value": value},
        )
    return value.strip()


def _require_str_list(
    value: Any, name: str, path: Path, *, upper: bool = False, lower: bool = False
) -> frozenset[str]:
    if not isinstance(value, list):
        raise ManifestError(
            f"Config field {name!r} in {path} must be a list of non-empty strings",
            details={"config_file": str(path), "field": name},
        )
    items: set[str] = set()
    for idx, item in enumerate(value):
        if not isinstance(item, str) or not item.strip():
            raise ManifestError(
                f"Config field '{name}[{idx}]' in {path} must be a non-empty string",
                details={"config_file": str(path), "field": f"{name}[{idx}]", "value": item},
            )
        token = item.strip()
        if upper:
            token = token.upper()
        elif lower:
            token = token.lower()
        items.add(token)
    return frozenset(items)


def _parse_local_files_mapping(value: Any, path: Path) -> dict[tuple[str, str, str], Path]:
    if not isinstance(value, dict):
        raise ManifestError(
            f"Config field 'local_files' in {path} must be an object mapping "
            "dataset_id -> profile -> variant -> path",
            details={"config_file": str(path), "field": "local_files"},
        )
    out: dict[tuple[str, str, str], Path] = {}
    for ds_id, profiles in value.items():
        if not isinstance(ds_id, str) or not ds_id.strip():
            raise ManifestError(
                f"Invalid dataset key {ds_id!r} in 'local_files' of {path}",
                details={"config_file": str(path), "field": "local_files"},
            )
        if not isinstance(profiles, dict):
            raise ManifestError(
                f"Config field 'local_files.{ds_id}' in {path} must be an object",
                details={"config_file": str(path), "field": f"local_files.{ds_id}"},
            )
        for prof_name, variants in profiles.items():
            if not isinstance(prof_name, str) or not prof_name.strip():
                raise ManifestError(
                    f"Invalid profile key {prof_name!r} in 'local_files.{ds_id}' of {path}",
                    details={"config_file": str(path), "field": f"local_files.{ds_id}"},
                )
            if not isinstance(variants, dict):
                raise ManifestError(
                    f"Config field 'local_files.{ds_id}.{prof_name}' in {path} must be an object",
                    details={"config_file": str(path), "field": f"local_files.{ds_id}.{prof_name}"},
                )
            for var_name, raw_path in variants.items():
                if not isinstance(var_name, str) or not var_name.strip():
                    raise ManifestError(
                        f"Invalid variant key {var_name!r} in 'local_files.{ds_id}.{prof_name}' of {path}",
                        details={
                            "config_file": str(path),
                            "field": f"local_files.{ds_id}.{prof_name}",
                        },
                    )
                if not isinstance(raw_path, str) or not raw_path.strip():
                    raise ManifestError(
                        f"Config field 'local_files.{ds_id}.{prof_name}.{var_name}' in {path} "
                        "must be a non-empty path string",
                        details={
                            "config_file": str(path),
                            "field": f"local_files.{ds_id}.{prof_name}.{var_name}",
                            "value": raw_path,
                        },
                    )
                key = (ds_id.strip().lower(), prof_name.strip().lower(), var_name.strip().lower())
                out[key] = Path(raw_path.strip()).expanduser()
    return out


def parse_config_file(path: Path) -> dict[str, Any]:
    """Parse and strictly validate a JSON runtime configuration file."""
    if not path.is_file():
        raise ManifestError(
            f"Configured JSON config file not found: {path}",
            details={"config_file": str(path)},
        )
    try:
        raw_text = path.read_text(encoding="utf-8")
        data = json.loads(raw_text)
    except (OSError, json.JSONDecodeError) as exc:
        raise ManifestError(
            f"Failed to parse JSON config file {path}: {exc}",
            details={"config_file": str(path)},
        ) from exc

    if not isinstance(data, dict):
        raise ManifestError(
            f"JSON config file {path} must contain a top-level object",
            details={"config_file": str(path)},
        )

    unknown = sorted(set(data.keys()) - _CONFIG_KEYS)
    if unknown:
        raise ManifestError(
            f"Unknown field(s) in JSON config file {path}: {unknown}",
            details={"config_file": str(path), "unknown_fields": unknown},
        )

    parsed: dict[str, Any] = {}
    if "cache_dir" in data:
        cache_val = _require_optional_non_empty_str(data["cache_dir"], "cache_dir", path)
        parsed["cache_dir"] = Path(cache_val).expanduser() if cache_val is not None else None
    if "offline" in data:
        parsed["offline"] = _require_bool_field(data["offline"], "offline", path)
    if "skip_build" in data:
        parsed["skip_build"] = _require_bool_field(data["skip_build"], "skip_build", path)
    if "prefer_release" in data:
        parsed["prefer_release"] = _require_bool_field(
            data["prefer_release"], "prefer_release", path
        )
    if "skip_build_tiers" in data:
        tiers = _require_str_list(data["skip_build_tiers"], "skip_build_tiers", path, upper=True)
        invalid_tiers = tiers - VALID_TIERS
        if invalid_tiers:
            raise ManifestError(
                f"Invalid tier(s) in skip_build_tiers of {path}: {sorted(invalid_tiers)}",
                details={"config_file": str(path), "invalid_tiers": sorted(invalid_tiers)},
            )
        parsed["skip_build_tiers"] = tiers
    if "skip_build_datasets" in data:
        parsed["skip_build_datasets"] = _require_str_list(
            data["skip_build_datasets"], "skip_build_datasets", path, lower=True
        )
    if "verify_mode" in data:
        raw_mode = data["verify_mode"]
        if not isinstance(raw_mode, str) or not raw_mode.strip():
            raise ManifestError(
                f"Config field 'verify_mode' in {path} must be a non-empty string",
                details={"config_file": str(path), "field": "verify_mode", "value": raw_mode},
            )
        norm_mode = raw_mode.strip().lower()
        if norm_mode not in VALID_VERIFY_MODES:
            raise ManifestError(
                f"Invalid verify_mode {norm_mode!r} in {path}; expected one of {sorted(VALID_VERIFY_MODES)}",
                details={"config_file": str(path), "verify_mode": norm_mode},
            )
        parsed["verify_mode"] = norm_mode
    if "mem_limit" in data:
        parsed["mem_limit"] = _require_optional_non_empty_str(data["mem_limit"], "mem_limit", path)
    if "local_files" in data:
        parsed["local_files"] = _parse_local_files_mapping(data["local_files"], path)
    return parsed


def _default_cache_dir_from_env(environ: Mapping[str, str]) -> Path:
    xdg = environ.get("XDG_CACHE_HOME")
    base = Path(xdg).expanduser() if xdg else Path.home() / ".cache"
    return base / "ltseq-benchmark-datasets"


@dataclass(frozen=True)
class CatalogConfig:
    """Resolved runtime configuration combining defaults, JSON config file, env vars, and CLI flags."""

    cache_dir: Path
    offline: bool = False
    skip_build: bool = False
    skip_build_tiers: frozenset[str] = frozenset()
    skip_build_datasets: frozenset[str] = frozenset()
    prefer_release: bool = True
    verify_mode: str = "full"
    mem_limit: str | None = None
    local_files: dict[tuple[str, str, str], Path] | None = None
    config_file_used: Path | None = None

    def should_skip_build(self, dataset_id: str, tier: str) -> bool:
        """Return whether rebuilding from upstream source should be skipped for this target."""
        if self.skip_build:
            return True
        if tier.upper() in self.skip_build_tiers:
            return True
        return dataset_id.lower() in self.skip_build_datasets

    def resolve_local_file(
        self, dataset_id: str, profile_name: str, variant_name: str
    ) -> Path | None:
        """Return an explicit local Parquet file override for ``(dataset, profile, variant)``."""
        if not self.local_files:
            return None
        key = (dataset_id.lower(), profile_name.lower(), variant_name.lower())
        return self.local_files.get(key)

    def local_file_overrides_for_profile(
        self, dataset_id: str, profile_name: str
    ) -> dict[str, Path]:
        """Return ``{variant_name: path}`` overrides matching a dataset/profile pair."""
        if not self.local_files:
            return {}
        ds_l = dataset_id.lower()
        prof_l = profile_name.lower()
        return {
            variant: path
            for (ds, prof, variant), path in self.local_files.items()
            if ds == ds_l and prof == prof_l
        }


def _find_config_file(
    explicit: Path | None,
    environ: Mapping[str, str],
    catalog_root: Path | None,
    *,
    discover_default: bool,
) -> Path | None:
    if explicit is not None:
        path = explicit.expanduser().resolve()
        if not path.is_file():
            raise ManifestError(
                f"Specified --config file does not exist: {path}",
                details={"config_file": str(path)},
            )
        return path
    env_override = environ.get("LTSEQ_DATASETS_CONFIG")
    if env_override:
        path = Path(env_override).expanduser().resolve()
        if not path.is_file():
            raise ManifestError(
                f"LTSEQ_DATASETS_CONFIG does not exist: {path}",
                details={"config_file": str(path)},
            )
        return path
    if not discover_default:
        return None
    candidates: list[Path] = []
    if catalog_root is not None:
        candidates.append(catalog_root / DEFAULT_CONFIG_FILENAME)
    xdg_config = environ.get("XDG_CONFIG_HOME")
    config_base = Path(xdg_config).expanduser() if xdg_config else Path.home() / ".config"
    candidates.append(config_base / "ltseq-benchmark-datasets" / "config.json")
    for cand in candidates:
        if cand.is_file():
            return cand.resolve()
    return None


def load_config(
    *,
    catalog_root: Path | None = None,
    config_file: Path | None = None,
    environ: Mapping[str, str] | None = None,
    cli_overrides: Mapping[str, Any] | None = None,
    discover_default: bool = True,
) -> CatalogConfig:
    """Resolve configuration with precedence: CLI > environment > JSON config > defaults."""
    active_env: Mapping[str, str] = os.environ if environ is None else environ
    resolved_config_file = _find_config_file(
        config_file, active_env, catalog_root, discover_default=discover_default
    )
    file_values = parse_config_file(resolved_config_file) if resolved_config_file else {}
    overrides = cli_overrides or {}

    raw_cache = overrides.get("cache_dir")
    env_cache = active_env.get("LTSEQ_DATASETS_CACHE_DIR", "").strip()
    if raw_cache is not None:
        cache_dir = Path(raw_cache).expanduser()
    elif env_cache:
        cache_dir = Path(env_cache).expanduser()
    elif file_values.get("cache_dir") is not None:
        cache_dir = file_values["cache_dir"]
    else:
        cache_dir = _default_cache_dir_from_env(active_env)

    if overrides.get("offline") is not None:
        offline = bool(overrides["offline"])
    elif "LTSEQ_DATASETS_OFFLINE" in active_env:
        offline = _parse_bool(active_env["LTSEQ_DATASETS_OFFLINE"], "LTSEQ_DATASETS_OFFLINE")
    else:
        offline = bool(file_values.get("offline", False))

    if overrides.get("skip_build") is not None:
        skip_build = bool(overrides["skip_build"])
    elif "LTSEQ_DATASETS_SKIP_BUILD" in active_env:
        skip_build = _parse_bool(
            active_env["LTSEQ_DATASETS_SKIP_BUILD"], "LTSEQ_DATASETS_SKIP_BUILD"
        )
    else:
        skip_build = bool(file_values.get("skip_build", False))

    if "LTSEQ_DATASETS_SKIP_BUILD_TIERS" in active_env:
        skip_build_tiers = _parse_csv_set(active_env["LTSEQ_DATASETS_SKIP_BUILD_TIERS"], upper=True)
        invalid_tiers = skip_build_tiers - VALID_TIERS
        if invalid_tiers:
            raise ManifestError(
                f"Invalid tier(s) in LTSEQ_DATASETS_SKIP_BUILD_TIERS: {sorted(invalid_tiers)}",
                details={"invalid_tiers": sorted(invalid_tiers)},
            )
    else:
        skip_build_tiers = file_values.get("skip_build_tiers", frozenset())

    if "LTSEQ_DATASETS_SKIP_BUILD_DATASETS" in active_env:
        skip_build_datasets = _parse_csv_set(
            active_env["LTSEQ_DATASETS_SKIP_BUILD_DATASETS"], lower=True
        )
    else:
        skip_build_datasets = file_values.get("skip_build_datasets", frozenset())

    if overrides.get("prefer_release") is not None:
        prefer_release = bool(overrides["prefer_release"])
    elif "LTSEQ_DATASETS_PREFER_RELEASE" in active_env:
        prefer_release = _parse_bool(
            active_env["LTSEQ_DATASETS_PREFER_RELEASE"], "LTSEQ_DATASETS_PREFER_RELEASE"
        )
    else:
        prefer_release = bool(file_values.get("prefer_release", True))

    raw_verify_mode = overrides.get("verify_mode")
    if raw_verify_mode is not None:
        verify_mode = str(raw_verify_mode).strip().lower()
    elif (
        "LTSEQ_DATASETS_VERIFY_MODE" in active_env
        and active_env["LTSEQ_DATASETS_VERIFY_MODE"].strip()
    ):
        verify_mode = active_env["LTSEQ_DATASETS_VERIFY_MODE"].strip().lower()
    else:
        verify_mode = str(file_values.get("verify_mode", "full"))
    if verify_mode not in VALID_VERIFY_MODES:
        raise ManifestError(
            f"Invalid verify_mode {verify_mode!r}; expected one of {sorted(VALID_VERIFY_MODES)}",
            details={"verify_mode": verify_mode},
        )

    raw_mem = overrides.get("mem_limit")
    if raw_mem is not None:
        mem_limit: str | None = str(raw_mem).strip() or None
    elif "LTSEQ_DATASETS_MEM_LIMIT" in active_env:
        mem_limit = active_env["LTSEQ_DATASETS_MEM_LIMIT"].strip() or None
    else:
        mem_limit = file_values.get("mem_limit")

    local_files: dict[tuple[str, str, str], Path] = dict(file_values.get("local_files", {}))
    for key, val in active_env.items():
        if not key.startswith(_LOCAL_FILE_PREFIX):
            continue
        suffix = key[len(_LOCAL_FILE_PREFIX) :]
        parts = suffix.split("__")
        if len(parts) != 3 or not all(parts):
            raise ManifestError(
                f"Invalid local file override variable {key!r}; expected "
                f"{_LOCAL_FILE_PREFIX}<DATASET_ID>__<PROFILE>__<VARIANT>",
                details={"variable": key},
            )
        ds_id, prof_name, var_name = (p.lower() for p in parts)
        raw_path = val.strip()
        if not raw_path:
            local_files.pop((ds_id, prof_name, var_name), None)
        else:
            local_files[(ds_id, prof_name, var_name)] = Path(raw_path).expanduser()

    return CatalogConfig(
        cache_dir=cache_dir,
        offline=offline,
        skip_build=skip_build,
        skip_build_tiers=skip_build_tiers,
        skip_build_datasets=skip_build_datasets,
        prefer_release=prefer_release,
        verify_mode=verify_mode,
        mem_limit=mem_limit,
        local_files=local_files,
        config_file_used=resolved_config_file,
    )


__all__ = [
    "CatalogConfig",
    "DEFAULT_CONFIG_FILENAME",
    "VALID_TIERS",
    "VALID_VERIFY_MODES",
    "load_config",
    "parse_config_file",
]
