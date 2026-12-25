"""Zero-dependency `.env` and environment-variable configuration for ltseq-benchmark-datasets."""

from __future__ import annotations

import os
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from ltseq_datasets.errors import ManifestError

VALID_TIERS = frozenset({"A", "B", "C", "D"})
VALID_VERIFY_MODES = frozenset({"full", "sha256"})
_LOCAL_FILE_PREFIX = "LTSEQ_DATASETS_LOCAL_FILE_"
_TRUE_VALUES = frozenset({"1", "true", "yes", "on"})
_FALSE_VALUES = frozenset({"0", "false", "no", "off", ""})


def _strip_inline_comment(value: str) -> str:
    """Strip an unquoted trailing ``# ...`` comment from a dotenv value."""
    in_single = False
    in_double = False
    escaped = False
    for idx, ch in enumerate(value):
        if escaped:
            escaped = False
            continue
        if ch == "\\" and in_double:
            escaped = True
            continue
        if ch == "'" and not in_double:
            in_single = not in_single
        elif ch == '"' and not in_single:
            in_double = not in_double
        elif (
            ch == "#" and not in_single and not in_double and (idx == 0 or value[idx - 1].isspace())
        ):
            return value[:idx].rstrip()
    return value.strip()


_DOUBLE_QUOTE_ESCAPES = {
    "n": "\n",
    "r": "\r",
    "t": "\t",
    '"': '"',
    "\\": "\\",
}


def _unquote(value: str) -> str:
    if len(value) >= 2 and value[0] == "'" and value[-1] == "'":
        return value[1:-1]
    if len(value) >= 2 and value[0] == '"' and value[-1] == '"':
        inner = value[1:-1]
        out: list[str] = []
        idx = 0
        length = len(inner)
        while idx < length:
            ch = inner[idx]
            if ch == "\\" and idx + 1 < length:
                nxt = inner[idx + 1]
                mapped = _DOUBLE_QUOTE_ESCAPES.get(nxt)
                if mapped is not None:
                    out.append(mapped)
                else:
                    out.append("\\")
                    out.append(nxt)
                idx += 2
            else:
                out.append(ch)
                idx += 1
        return "".join(out)
    return value


def parse_dotenv_file(path: Path) -> dict[str, str]:
    """Parse a simple ``KEY=VALUE`` ``.env`` file without third-party dependencies."""
    if not path.is_file():
        raise ManifestError(
            f"Configured .env file not found: {path}",
            details={"env_file": str(path)},
        )
    parsed: dict[str, str] = {}
    try:
        content = path.read_text(encoding="utf-8")
    except OSError as exc:
        raise ManifestError(
            f"Failed to read .env file {path}: {exc}",
            details={"env_file": str(path)},
        ) from exc

    for lineno, raw_line in enumerate(content.splitlines(), start=1):
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        if line.startswith("export "):
            line = line[len("export ") :].lstrip()
        if "=" not in line:
            raise ManifestError(
                f"Invalid line {lineno} in .env file {path}: expected KEY=VALUE",
                details={"env_file": str(path), "line": lineno},
            )
        key, raw_val = line.split("=", 1)
        key = key.strip()
        if not key or not all(ch.isalnum() or ch == "_" for ch in key):
            raise ManifestError(
                f"Invalid variable name {key!r} at line {lineno} in .env file {path}",
                details={"env_file": str(path), "line": lineno, "key": key},
            )
        cleaned = _strip_inline_comment(raw_val.strip())
        parsed[key] = _unquote(cleaned)
    return parsed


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


def _default_cache_dir_from_env(merged: Mapping[str, str]) -> Path:
    env_cache = merged.get("LTSEQ_DATASETS_CACHE_DIR")
    if env_cache:
        return Path(env_cache).expanduser()
    xdg = merged.get("XDG_CACHE_HOME")
    base = Path(xdg).expanduser() if xdg else Path.home() / ".cache"
    return base / "ltseq-benchmark-datasets"


@dataclass(frozen=True)
class CatalogConfig:
    """Resolved runtime configuration combining defaults, ``.env``, env vars, and CLI flags."""

    cache_dir: Path
    offline: bool = False
    skip_build: bool = False
    skip_build_tiers: frozenset[str] = frozenset()
    skip_build_datasets: frozenset[str] = frozenset()
    prefer_release: bool = True
    verify_mode: str = "full"
    mem_limit: str | None = None
    local_files: dict[tuple[str, str, str], Path] | None = None
    env_file_used: Path | None = None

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


def _find_env_file(
    explicit: Path | None,
    environ: Mapping[str, str],
    catalog_root: Path | None,
) -> Path | None:
    if explicit is not None:
        path = explicit.expanduser().resolve()
        if not path.is_file():
            raise ManifestError(
                f"Specified --env-file does not exist: {path}",
                details={"env_file": str(path)},
            )
        return path
    env_override = environ.get("LTSEQ_DATASETS_ENV_FILE")
    if env_override:
        path = Path(env_override).expanduser().resolve()
        if not path.is_file():
            raise ManifestError(
                f"LTSEQ_DATASETS_ENV_FILE does not exist: {path}",
                details={"env_file": str(path)},
            )
        return path
    candidates: list[Path] = [Path.cwd() / ".env"]
    if catalog_root is not None:
        candidates.append(catalog_root / ".env")
    for cand in candidates:
        if cand.is_file():
            return cand.resolve()
    return None


def load_config(
    *,
    catalog_root: Path | None = None,
    env_file: Path | None = None,
    environ: Mapping[str, str] | None = None,
    cli_overrides: Mapping[str, Any] | None = None,
) -> CatalogConfig:
    """Resolve configuration with precedence: CLI > environment > ``.env`` > defaults."""
    active_env: Mapping[str, str] = os.environ if environ is None else environ
    resolved_env_file = _find_env_file(env_file, active_env, catalog_root)
    dotenv_values = parse_dotenv_file(resolved_env_file) if resolved_env_file else {}

    # Environment variables always take precedence over .env values.
    merged: dict[str, str] = dict(dotenv_values)
    merged.update(active_env)
    overrides = cli_overrides or {}

    raw_cache = overrides.get("cache_dir")
    cache_dir = (
        Path(raw_cache).expanduser()
        if raw_cache is not None
        else _default_cache_dir_from_env(merged)
    )

    if overrides.get("offline") is not None:
        offline = bool(overrides["offline"])
    elif "LTSEQ_DATASETS_OFFLINE" in merged:
        offline = _parse_bool(merged["LTSEQ_DATASETS_OFFLINE"], "LTSEQ_DATASETS_OFFLINE")
    else:
        offline = False

    if overrides.get("skip_build") is not None:
        skip_build = bool(overrides["skip_build"])
    elif "LTSEQ_DATASETS_SKIP_BUILD" in merged:
        skip_build = _parse_bool(merged["LTSEQ_DATASETS_SKIP_BUILD"], "LTSEQ_DATASETS_SKIP_BUILD")
    else:
        skip_build = False

    skip_build_tiers = _parse_csv_set(merged.get("LTSEQ_DATASETS_SKIP_BUILD_TIERS"), upper=True)
    invalid_tiers = skip_build_tiers - VALID_TIERS
    if invalid_tiers:
        raise ManifestError(
            f"Invalid tier(s) in LTSEQ_DATASETS_SKIP_BUILD_TIERS: {sorted(invalid_tiers)}",
            details={"invalid_tiers": sorted(invalid_tiers)},
        )

    skip_build_datasets = _parse_csv_set(
        merged.get("LTSEQ_DATASETS_SKIP_BUILD_DATASETS"), lower=True
    )

    if overrides.get("prefer_release") is not None:
        prefer_release = bool(overrides["prefer_release"])
    elif "LTSEQ_DATASETS_PREFER_RELEASE" in merged:
        prefer_release = _parse_bool(
            merged["LTSEQ_DATASETS_PREFER_RELEASE"], "LTSEQ_DATASETS_PREFER_RELEASE"
        )
    else:
        prefer_release = True

    raw_verify_mode = overrides.get("verify_mode")
    if raw_verify_mode is not None:
        verify_mode = str(raw_verify_mode).strip().lower()
    elif "LTSEQ_DATASETS_VERIFY_MODE" in merged and merged["LTSEQ_DATASETS_VERIFY_MODE"].strip():
        verify_mode = merged["LTSEQ_DATASETS_VERIFY_MODE"].strip().lower()
    else:
        verify_mode = "full"
    if verify_mode not in VALID_VERIFY_MODES:
        raise ManifestError(
            f"Invalid verify_mode {verify_mode!r}; expected one of {sorted(VALID_VERIFY_MODES)}",
            details={"verify_mode": verify_mode},
        )

    raw_mem = overrides.get("mem_limit")
    if raw_mem is not None:
        mem_limit: str | None = str(raw_mem).strip() or None
    else:
        mem_limit = merged.get("LTSEQ_DATASETS_MEM_LIMIT", "").strip() or None

    local_files: dict[tuple[str, str, str], Path] = {}
    for key, val in merged.items():
        if not key.startswith(_LOCAL_FILE_PREFIX):
            continue
        raw_path = val.strip()
        if not raw_path:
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
        env_file_used=resolved_env_file,
    )


__all__ = [
    "CatalogConfig",
    "VALID_TIERS",
    "VALID_VERIFY_MODES",
    "load_config",
    "parse_dotenv_file",
]
