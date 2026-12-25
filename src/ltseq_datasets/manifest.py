"""Dataset manifest v1 data model, loading, canonical digest pinning, and validation."""

from __future__ import annotations

import json
import re
import shutil
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from ltseq_datasets.config import CatalogConfig

from ltseq_datasets.errors import (
    CacheMissingOfflineError,
    CorruptedCacheError,
    ManifestDigestMismatchError,
    ManifestError,
    ReasonCode,
)
from ltseq_datasets.hashing import canonical_manifest_digest, sha256_file

GITHUB_RELEASE_ASSET_MAX_BYTES = 2 * 1024 * 1024 * 1024  # 2 GiB hard GitHub Release limit

_HEX64_RE = re.compile(r"^[0-9a-f]{64}$")
_SNAPSHOT_ID_RE = re.compile(r"^v[0-9]+\.[0-9]+\.[0-9]+$")
_DATASET_ID_RE = re.compile(r"^[a-z][a-z0-9_]*$")
_VALID_DIRECTIONS = frozenset({"asc", "desc"})
_VALID_ORDERING_MODES = frozenset({"source", "sorted"})
_VALID_SELECTION_STRATEGIES = frozenset({"full", "uniform_stride"})
_VALID_COMPRESSIONS = frozenset({"zstd", "snappy", "gzip", "none"})
_VALID_ACCESS_MODES = frozenset({"anonymous_https"})
_VALID_SOURCE_FORMATS = frozenset({"parquet", "gh_archive_ndjson_gz", "wikimedia_pageviews_gz"})
_VALID_TIERS = frozenset({"A", "B", "C", "D"})
_VALID_DISTRIBUTIONS = frozenset({"release_asset", "rebuild_only"})
_VALID_ANONYMIZATION_METHODS = frozenset({"gh_archive_pseudonymize_v1"})


def _require_hex64(value: Any, field_name: str) -> str:
    if not isinstance(value, str) or not _HEX64_RE.match(value):
        raise ManifestError(
            f"Field {field_name!r} must be a 64-character lowercase hex SHA-256 digest",
            details={"field": field_name, "value": value},
        )
    return value


def _require_non_empty_str(value: Any, field_name: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise ManifestError(
            f"Field {field_name!r} must be a non-empty string",
            details={"field": field_name, "value": value},
        )
    return value


def _require_dict(value: Any, field_name: str) -> dict[str, Any]:
    if not isinstance(value, dict):
        raise ManifestError(
            f"Field {field_name!r} must be an object",
            details={"field": field_name},
        )
    return value


def _require_int(value: Any, field_name: str, *, minimum: int = 0) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < minimum:
        raise ManifestError(
            f"Field {field_name!r} must be an integer >= {minimum}",
            details={"field": field_name, "value": value},
        )
    return value


def _reject_unknown_keys(d: dict[str, Any], allowed: frozenset[str], prefix: str) -> None:
    unknown = sorted(set(d.keys()) - allowed)
    if unknown:
        raise ManifestError(
            f"Unknown field(s) in {prefix}: {unknown}",
            details={"field": prefix, "unknown_fields": unknown},
        )


_PROVENANCE_KEYS = frozenset(
    {
        "publisher",
        "source_page_url",
        "license_name",
        "terms_url",
        "attribution",
        "disclaimer",
        "redistribution_allowed",
        "access_mode",
        "retrieved_at",
    }
)
_SOURCE_FILE_KEYS = frozenset(
    {
        "source_id",
        "filename",
        "url",
        "revision",
        "size_bytes",
        "sha256",
        "format",
        "source_timestamp",
        "etag",
        "last_modified",
    }
)
_COLUMN_SCHEMA_KEYS = frozenset({"name", "arrow_type", "nullable"})
_SORT_KEY_KEYS = frozenset({"column", "direction"})
_ORDERING_KEYS = frozenset({"mode", "keys", "null_order", "tie_breaker"})
_SELECTION_KEYS = frozenset({"strategy", "target_rows", "formula"})
_PHYSICAL_LAYOUT_KEYS = frozenset(
    {
        "format",
        "version",
        "data_page_version",
        "compression",
        "compression_level",
        "use_dictionary",
        "write_statistics",
        "store_schema",
    }
)
_BOUNDARY_STATS_KEYS = frozenset(
    {
        "key_column",
        "row_count",
        "distinct_values",
        "null_count",
        "run_count",
        "avg_run_length",
        "max_run_length",
        "boundary_density",
    }
)
_ANONYMIZATION_KEYS = frozenset({"method", "salt", "preserved_columns", "pseudonymized_columns"})
_VARIANT_KEYS = frozenset(
    {
        "filename",
        "release_asset_url",
        "ordering",
        "row_count",
        "row_groups",
        "size_bytes",
        "file_sha256",
        "row_order_digest",
        "row_multiset_digest",
        "boundary_stats",
    }
)
_PROFILE_KEYS = frozenset(
    {"description", "tier", "distribution", "row_group_size", "selection", "variants"}
)
_MANIFEST_KEYS = frozenset(
    {
        "manifest_version",
        "snapshot_id",
        "dataset_id",
        "title",
        "description",
        "category",
        "anonymization",
        "provenance",
        "sources",
        "schema",
        "physical_layout",
        "profiles",
        "tool_versions",
    }
)
_TOOL_VERSION_KEYS = frozenset({"catalog_package", "python", "duckdb"})
_SNAPSHOT_INDEX_KEYS = frozenset({"manifest_version", "snapshot_id", "created_at", "datasets"})
_SNAPSHOT_ENTRY_KEYS = frozenset({"dataset_id", "manifest_file", "manifest_digest"})


@dataclass(frozen=True)
class ProvenanceSpec:
    publisher: str
    source_page_url: str
    license_name: str
    terms_url: str
    attribution: str
    redistribution_allowed: bool
    access_mode: str
    retrieved_at: str
    disclaimer: str | None = None

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> ProvenanceSpec:
        d = _require_dict(data, "provenance")
        _reject_unknown_keys(d, _PROVENANCE_KEYS, "provenance")
        access_mode = _require_non_empty_str(d.get("access_mode"), "provenance.access_mode")
        if access_mode not in _VALID_ACCESS_MODES:
            raise ManifestError(
                f"Unsupported access_mode {access_mode!r}",
                details={"access_mode": access_mode},
            )
        redist = d.get("redistribution_allowed")
        if not isinstance(redist, bool):
            raise ManifestError("Field 'provenance.redistribution_allowed' must be a boolean")
        disclaimer = d.get("disclaimer")
        if disclaimer is not None and not isinstance(disclaimer, str):
            raise ManifestError("Field 'provenance.disclaimer' must be a string or null")
        return cls(
            publisher=_require_non_empty_str(d.get("publisher"), "provenance.publisher"),
            source_page_url=_require_non_empty_str(
                d.get("source_page_url"), "provenance.source_page_url"
            ),
            license_name=_require_non_empty_str(d.get("license_name"), "provenance.license_name"),
            terms_url=_require_non_empty_str(d.get("terms_url"), "provenance.terms_url"),
            attribution=_require_non_empty_str(d.get("attribution"), "provenance.attribution"),
            redistribution_allowed=redist,
            access_mode=access_mode,
            retrieved_at=_require_non_empty_str(d.get("retrieved_at"), "provenance.retrieved_at"),
            disclaimer=disclaimer,
        )


@dataclass(frozen=True)
class SourceFileSpec:
    source_id: str
    filename: str
    url: str
    revision: str
    size_bytes: int
    sha256: str
    format: str
    source_timestamp: str | None = None
    etag: str | None = None
    last_modified: str | None = None

    @classmethod
    def from_dict(cls, data: dict[str, Any], index: int) -> SourceFileSpec:
        prefix = f"sources[{index}]"
        d = _require_dict(data, prefix)
        _reject_unknown_keys(d, _SOURCE_FILE_KEYS, prefix)
        url = _require_non_empty_str(d.get("url"), f"{prefix}.url")
        if not (url.startswith("https://") or url.startswith("http://")):
            raise ManifestError(f"Field '{prefix}.url' must use http:// or https://")
        fmt = _require_non_empty_str(d.get("format"), f"{prefix}.format")
        if fmt not in _VALID_SOURCE_FORMATS:
            raise ManifestError(f"Unsupported source format {fmt!r} in {prefix}")
        source_timestamp = d.get("source_timestamp")
        if source_timestamp is not None and (
            not isinstance(source_timestamp, str) or not source_timestamp.strip()
        ):
            raise ManifestError(
                f"Field '{prefix}.source_timestamp' must be a non-empty string or null"
            )
        if fmt == "wikimedia_pageviews_gz":
            if source_timestamp is None:
                raise ManifestError(
                    f"Field '{prefix}.source_timestamp' is required for format 'wikimedia_pageviews_gz'"
                )
            from datetime import UTC, datetime

            try:
                parsed = datetime.fromisoformat(source_timestamp.replace("Z", "+00:00"))
                if parsed.tzinfo is None:
                    raise ValueError("timestamp must include timezone (e.g. 'Z')")
                parsed.astimezone(UTC)
            except ValueError as exc:
                raise ManifestError(
                    f"Invalid ISO-8601 UTC source_timestamp {source_timestamp!r} in {prefix}: {exc}"
                ) from exc
        return cls(
            source_id=_require_non_empty_str(d.get("source_id"), f"{prefix}.source_id"),
            filename=_require_non_empty_str(d.get("filename"), f"{prefix}.filename"),
            url=url,
            revision=_require_non_empty_str(d.get("revision"), f"{prefix}.revision"),
            size_bytes=_require_int(d.get("size_bytes"), f"{prefix}.size_bytes", minimum=1),
            sha256=_require_hex64(d.get("sha256"), f"{prefix}.sha256"),
            format=fmt,
            source_timestamp=source_timestamp,
            etag=d.get("etag"),
            last_modified=d.get("last_modified"),
        )


@dataclass(frozen=True)
class ColumnSchema:
    name: str
    arrow_type: str
    nullable: bool

    @classmethod
    def from_dict(cls, data: dict[str, Any], index: int) -> ColumnSchema:
        prefix = f"schema[{index}]"
        d = _require_dict(data, prefix)
        _reject_unknown_keys(d, _COLUMN_SCHEMA_KEYS, prefix)
        nullable = d.get("nullable")
        if not isinstance(nullable, bool):
            raise ManifestError(f"Field '{prefix}.nullable' must be a boolean")
        return cls(
            name=_require_non_empty_str(d.get("name"), f"{prefix}.name"),
            arrow_type=_require_non_empty_str(d.get("arrow_type"), f"{prefix}.arrow_type"),
            nullable=nullable,
        )


@dataclass(frozen=True)
class SortKeySpec:
    column: str
    direction: str = "asc"

    @classmethod
    def from_dict(cls, data: dict[str, Any], prefix: str) -> SortKeySpec:
        d = _require_dict(data, prefix)
        _reject_unknown_keys(d, _SORT_KEY_KEYS, prefix)
        direction = _require_non_empty_str(d.get("direction"), f"{prefix}.direction")
        if direction not in _VALID_DIRECTIONS:
            raise ManifestError(
                f"Invalid sort direction {direction!r} in {prefix}",
                details={"direction": direction},
            )
        return cls(
            column=_require_non_empty_str(d.get("column"), f"{prefix}.column"),
            direction=direction,
        )


@dataclass(frozen=True)
class OrderingSpec:
    mode: str
    keys: tuple[SortKeySpec, ...]
    null_order: str
    tie_breaker: str

    @classmethod
    def from_dict(cls, data: dict[str, Any], prefix: str) -> OrderingSpec:
        d = _require_dict(data, prefix)
        _reject_unknown_keys(d, _ORDERING_KEYS, prefix)
        mode = _require_non_empty_str(d.get("mode"), f"{prefix}.mode")
        if mode not in _VALID_ORDERING_MODES:
            raise ManifestError(f"Invalid ordering mode {mode!r} in {prefix}")
        null_order = _require_non_empty_str(d.get("null_order"), f"{prefix}.null_order")
        if null_order != "nulls_last":
            raise ManifestError(
                f"Unsupported null_order {null_order!r} in {prefix}; only 'nulls_last' is supported"
            )
        raw_keys = d.get("keys")
        if not isinstance(raw_keys, list):
            raise ManifestError(f"Field '{prefix}.keys' must be a list")
        keys = tuple(
            SortKeySpec.from_dict(item, f"{prefix}.keys[{i}]") for i, item in enumerate(raw_keys)
        )
        return cls(
            mode=mode,
            keys=keys,
            null_order=null_order,
            tie_breaker=_require_non_empty_str(d.get("tie_breaker"), f"{prefix}.tie_breaker"),
        )


@dataclass(frozen=True)
class SelectionSpec:
    strategy: str
    target_rows: int | None
    formula: str

    @classmethod
    def from_dict(cls, data: dict[str, Any], prefix: str) -> SelectionSpec:
        d = _require_dict(data, prefix)
        _reject_unknown_keys(d, _SELECTION_KEYS, prefix)
        strategy = _require_non_empty_str(d.get("strategy"), f"{prefix}.strategy")
        if strategy not in _VALID_SELECTION_STRATEGIES:
            raise ManifestError(f"Unsupported selection strategy {strategy!r} in {prefix}")
        target_rows = d.get("target_rows")
        if strategy == "uniform_stride":
            target_rows = _require_int(target_rows, f"{prefix}.target_rows", minimum=1)
        elif target_rows is not None:
            target_rows = _require_int(target_rows, f"{prefix}.target_rows", minimum=0)
        return cls(
            strategy=strategy,
            target_rows=target_rows,
            formula=_require_non_empty_str(d.get("formula"), f"{prefix}.formula"),
        )


@dataclass(frozen=True)
class PhysicalLayoutSpec:
    format: str
    version: str
    data_page_version: str
    compression: str
    compression_level: int | None
    use_dictionary: bool
    write_statistics: bool
    store_schema: bool

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> PhysicalLayoutSpec:
        d = _require_dict(data, "physical_layout")
        _reject_unknown_keys(d, _PHYSICAL_LAYOUT_KEYS, "physical_layout")
        fmt = _require_non_empty_str(d.get("format"), "physical_layout.format")
        if fmt != "parquet":
            raise ManifestError(f"Unsupported physical layout format {fmt!r}")
        comp = _require_non_empty_str(d.get("compression"), "physical_layout.compression")
        if comp not in _VALID_COMPRESSIONS:
            raise ManifestError(f"Unsupported compression {comp!r}")
        level = d.get("compression_level")
        if level is not None and (isinstance(level, bool) or not isinstance(level, int)):
            raise ManifestError("Field 'physical_layout.compression_level' must be int or null")
        for flag in ("use_dictionary", "write_statistics", "store_schema"):
            if not isinstance(d.get(flag), bool):
                raise ManifestError(f"Field 'physical_layout.{flag}' must be a boolean")
        return cls(
            format=fmt,
            version=_require_non_empty_str(d.get("version"), "physical_layout.version"),
            data_page_version=_require_non_empty_str(
                d.get("data_page_version"), "physical_layout.data_page_version"
            ),
            compression=comp,
            compression_level=level,
            use_dictionary=d["use_dictionary"],
            write_statistics=d["write_statistics"],
            store_schema=d["store_schema"],
        )


@dataclass(frozen=True)
class BoundaryStats:
    key_column: str
    row_count: int
    distinct_values: int
    null_count: int
    run_count: int
    avg_run_length: float
    max_run_length: int
    boundary_density: float

    @classmethod
    def from_dict(cls, data: dict[str, Any], prefix: str) -> BoundaryStats:
        d = _require_dict(data, prefix)
        _reject_unknown_keys(d, _BOUNDARY_STATS_KEYS, prefix)
        avg = d.get("avg_run_length")
        density = d.get("boundary_density")
        if isinstance(avg, bool) or not isinstance(avg, (int, float)) or avg < 0:
            raise ManifestError(f"Field '{prefix}.avg_run_length' must be a number >= 0")
        if (
            isinstance(density, bool)
            or not isinstance(density, (int, float))
            or not (0 <= density <= 1)
        ):
            raise ManifestError(f"Field '{prefix}.boundary_density' must be in [0, 1]")
        return cls(
            key_column=_require_non_empty_str(d.get("key_column"), f"{prefix}.key_column"),
            row_count=_require_int(d.get("row_count"), f"{prefix}.row_count", minimum=0),
            distinct_values=_require_int(
                d.get("distinct_values"), f"{prefix}.distinct_values", minimum=0
            ),
            null_count=_require_int(d.get("null_count"), f"{prefix}.null_count", minimum=0),
            run_count=_require_int(d.get("run_count"), f"{prefix}.run_count", minimum=0),
            avg_run_length=float(avg),
            max_run_length=_require_int(
                d.get("max_run_length"), f"{prefix}.max_run_length", minimum=0
            ),
            boundary_density=float(density),
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "key_column": self.key_column,
            "row_count": self.row_count,
            "distinct_values": self.distinct_values,
            "null_count": self.null_count,
            "run_count": self.run_count,
            "avg_run_length": self.avg_run_length,
            "max_run_length": self.max_run_length,
            "boundary_density": self.boundary_density,
        }


@dataclass(frozen=True)
class AnonymizationSpec:
    method: str
    salt: str
    preserved_columns: tuple[str, ...]
    pseudonymized_columns: tuple[str, ...]

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> AnonymizationSpec:
        d = _require_dict(data, "anonymization")
        _reject_unknown_keys(d, _ANONYMIZATION_KEYS, "anonymization")
        method = _require_non_empty_str(d.get("method"), "anonymization.method")
        if method not in _VALID_ANONYMIZATION_METHODS:
            raise ManifestError(
                f"Unsupported anonymization method {method!r}",
                details={"method": method},
            )
        salt = _require_non_empty_str(d.get("salt"), "anonymization.salt")
        raw_preserved = d.get("preserved_columns")
        if not isinstance(raw_preserved, list) or not all(
            isinstance(c, str) and c.strip() for c in raw_preserved
        ):
            raise ManifestError(
                "Field 'anonymization.preserved_columns' must be a list of non-empty strings"
            )
        raw_pseudo = d.get("pseudonymized_columns")
        if (
            not isinstance(raw_pseudo, list)
            or not raw_pseudo
            or not all(isinstance(c, str) and c.strip() for c in raw_pseudo)
        ):
            raise ManifestError(
                "Field 'anonymization.pseudonymized_columns' must be a non-empty list of non-empty strings"
            )
        return cls(
            method=method,
            salt=salt,
            preserved_columns=tuple(raw_preserved),
            pseudonymized_columns=tuple(raw_pseudo),
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "method": self.method,
            "salt": self.salt,
            "preserved_columns": list(self.preserved_columns),
            "pseudonymized_columns": list(self.pseudonymized_columns),
        }


@dataclass(frozen=True)
class VariantSpec:
    name: str
    filename: str
    ordering: OrderingSpec
    row_count: int
    row_groups: int
    size_bytes: int
    file_sha256: str
    row_order_digest: str
    row_multiset_digest: str
    boundary_stats: BoundaryStats
    release_asset_url: str | None = None

    @classmethod
    def from_dict(cls, name: str, data: dict[str, Any], prefix: str) -> VariantSpec:
        d = _require_dict(data, prefix)
        _reject_unknown_keys(d, _VARIANT_KEYS, prefix)
        raw_url = d.get("release_asset_url")
        if raw_url is not None:
            release_asset_url = _require_non_empty_str(raw_url, f"{prefix}.release_asset_url")
            if not (
                release_asset_url.startswith("https://") or release_asset_url.startswith("http://")
            ):
                raise ManifestError(
                    f"Field '{prefix}.release_asset_url' must use http:// or https://"
                )
        else:
            release_asset_url = None
        return cls(
            name=name,
            filename=_require_non_empty_str(d.get("filename"), f"{prefix}.filename"),
            ordering=OrderingSpec.from_dict(d.get("ordering"), f"{prefix}.ordering"),
            row_count=_require_int(d.get("row_count"), f"{prefix}.row_count", minimum=0),
            row_groups=_require_int(d.get("row_groups"), f"{prefix}.row_groups", minimum=0),
            size_bytes=_require_int(d.get("size_bytes"), f"{prefix}.size_bytes", minimum=1),
            file_sha256=_require_hex64(d.get("file_sha256"), f"{prefix}.file_sha256"),
            row_order_digest=_require_hex64(
                d.get("row_order_digest"), f"{prefix}.row_order_digest"
            ),
            row_multiset_digest=_require_hex64(
                d.get("row_multiset_digest"), f"{prefix}.row_multiset_digest"
            ),
            boundary_stats=BoundaryStats.from_dict(
                d.get("boundary_stats"), f"{prefix}.boundary_stats"
            ),
            release_asset_url=release_asset_url,
        )


@dataclass(frozen=True)
class ProfileSpec:
    name: str
    description: str
    row_group_size: int
    selection: SelectionSpec
    variants: dict[str, VariantSpec]
    tier: str = "D"
    distribution: str = "release_asset"

    @classmethod
    def from_dict(cls, name: str, data: dict[str, Any]) -> ProfileSpec:
        prefix = f"profiles.{name}"
        d = _require_dict(data, prefix)
        _reject_unknown_keys(d, _PROFILE_KEYS, prefix)
        raw_tier = d.get("tier", "D")
        tier = _require_non_empty_str(raw_tier, f"{prefix}.tier").upper()
        if tier not in _VALID_TIERS:
            raise ManifestError(
                f"Invalid tier {tier!r} in {prefix}; expected one of {sorted(_VALID_TIERS)}"
            )
        raw_dist = d.get("distribution", "release_asset")
        distribution = _require_non_empty_str(raw_dist, f"{prefix}.distribution")
        if distribution not in _VALID_DISTRIBUTIONS:
            raise ManifestError(
                f"Invalid distribution {distribution!r} in {prefix}; "
                f"expected one of {sorted(_VALID_DISTRIBUTIONS)}"
            )
        raw_variants = _require_dict(d.get("variants"), f"{prefix}.variants")
        if not raw_variants:
            raise ManifestError(f"Profile {name!r} must define at least one variant")
        variants = {
            vname: VariantSpec.from_dict(vname, vdata, f"{prefix}.variants.{vname}")
            for vname, vdata in raw_variants.items()
        }
        return cls(
            name=name,
            description=_require_non_empty_str(d.get("description"), f"{prefix}.description"),
            row_group_size=_require_int(
                d.get("row_group_size"), f"{prefix}.row_group_size", minimum=1
            ),
            selection=SelectionSpec.from_dict(d.get("selection"), f"{prefix}.selection"),
            variants=variants,
            tier=tier,
            distribution=distribution,
        )


@dataclass(frozen=True)
class DatasetManifest:
    manifest_version: int
    snapshot_id: str
    dataset_id: str
    title: str
    description: str
    category: str
    provenance: ProvenanceSpec
    sources: tuple[SourceFileSpec, ...]
    schema: tuple[ColumnSchema, ...]
    physical_layout: PhysicalLayoutSpec
    profiles: dict[str, ProfileSpec]
    tool_versions: dict[str, str]
    anonymization: AnonymizationSpec | None = None

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> DatasetManifest:
        d = _require_dict(data, "manifest")
        _reject_unknown_keys(d, _MANIFEST_KEYS, "manifest")
        version = d.get("manifest_version")
        if version != 1:
            raise ManifestError(
                f"Unsupported manifest_version {version!r}; expected 1",
                details={"manifest_version": version},
            )
        snapshot_id = _require_non_empty_str(d.get("snapshot_id"), "snapshot_id")
        if not _SNAPSHOT_ID_RE.match(snapshot_id):
            raise ManifestError(
                f"Invalid snapshot_id {snapshot_id!r}; expected semver tag like 'v0.1.0'"
            )
        dataset_id = _require_non_empty_str(d.get("dataset_id"), "dataset_id")
        if not _DATASET_ID_RE.match(dataset_id):
            raise ManifestError(
                f"Invalid dataset_id {dataset_id!r}; expected lowercase snake_case identifier"
            )
        category = _require_non_empty_str(d.get("category"), "category")
        if category != "public_real":
            raise ManifestError(
                f"Invalid dataset category {category!r}; catalog only accepts 'public_real' datasets (keep synthetic cases in LTSeq)",
                details={"category": category},
            )
        raw_sources = d.get("sources")
        if not isinstance(raw_sources, list) or not raw_sources:
            raise ManifestError("Field 'sources' must be a non-empty list")
        raw_schema = d.get("schema")
        if not isinstance(raw_schema, list) or not raw_schema:
            raise ManifestError("Field 'schema' must be a non-empty list")
        raw_profiles = _require_dict(d.get("profiles"), "profiles")
        if not raw_profiles:
            raise ManifestError("Field 'profiles' must define at least one profile")
        raw_tools = _require_dict(d.get("tool_versions"), "tool_versions")
        _reject_unknown_keys(raw_tools, _TOOL_VERSION_KEYS, "tool_versions")
        tool_versions = {
            k: _require_non_empty_str(raw_tools.get(k), f"tool_versions.{k}")
            for k in ("catalog_package", "python", "duckdb")
        }
        raw_anon = d.get("anonymization")
        anonymization = AnonymizationSpec.from_dict(raw_anon) if raw_anon is not None else None

        manifest = cls(
            manifest_version=version,
            snapshot_id=snapshot_id,
            dataset_id=dataset_id,
            title=_require_non_empty_str(d.get("title"), "title"),
            description=_require_non_empty_str(d.get("description"), "description"),
            category=category,
            provenance=ProvenanceSpec.from_dict(d.get("provenance")),
            sources=tuple(SourceFileSpec.from_dict(s, i) for i, s in enumerate(raw_sources)),
            schema=tuple(ColumnSchema.from_dict(c, i) for i, c in enumerate(raw_schema)),
            physical_layout=PhysicalLayoutSpec.from_dict(d.get("physical_layout")),
            profiles={
                pname: ProfileSpec.from_dict(pname, pdata) for pname, pdata in raw_profiles.items()
            },
            tool_versions=tool_versions,
            anonymization=anonymization,
        )
        validate_manifest_invariants(manifest)
        return manifest


@dataclass(frozen=True)
class SnapshotEntry:
    dataset_id: str
    manifest_file: str
    manifest_digest: str


@dataclass(frozen=True)
class SnapshotIndex:
    snapshot_id: str
    manifest_version: int
    created_at: str
    datasets: tuple[SnapshotEntry, ...]


def validate_manifest_invariants(manifest: DatasetManifest) -> None:
    """Validate cross-field semantic invariants on a parsed manifest."""
    seen_source_ids: set[str] = set()
    seen_source_filenames: set[str] = set()
    for src in manifest.sources:
        if src.source_id in seen_source_ids:
            raise ManifestError(f"Duplicate source_id {src.source_id!r}")
        if src.filename in seen_source_filenames:
            raise ManifestError(f"Duplicate source filename {src.filename!r}")
        seen_source_ids.add(src.source_id)
        seen_source_filenames.add(src.filename)

    schema_cols = [c.name for c in manifest.schema]
    schema_col_set = set(schema_cols)
    if len(schema_col_set) != len(schema_cols):
        raise ManifestError("Schema contains duplicate column names")

    if manifest.anonymization is not None:
        anon = manifest.anonymization
        preserved_set = set(anon.preserved_columns)
        pseudo_set = set(anon.pseudonymized_columns)
        missing_cols = (preserved_set | pseudo_set) - schema_col_set
        if missing_cols:
            raise ManifestError(
                f"Anonymization references unknown schema column(s): {sorted(missing_cols)}"
            )
        overlap = preserved_set & pseudo_set
        if overlap:
            raise ManifestError(
                f"Columns cannot be both preserved and pseudonymized: {sorted(overlap)}"
            )

    for pname, profile in manifest.profiles.items():
        if "original" in profile.variants and "ordered" in profile.variants:
            orig = profile.variants["original"]
            ord_v = profile.variants["ordered"]
            if orig.row_count != ord_v.row_count:
                raise ManifestError(
                    f"Profile {pname!r} original/ordered row_count mismatch: "
                    f"{orig.row_count} != {ord_v.row_count}",
                    reason_code=ReasonCode.ROW_MEMBERSHIP_MISMATCH,
                )
            if orig.row_multiset_digest != ord_v.row_multiset_digest:
                raise ManifestError(
                    f"Profile {pname!r} original/ordered row_multiset_digest mismatch",
                    reason_code=ReasonCode.ROW_MEMBERSHIP_MISMATCH,
                )
        for vname, variant in profile.variants.items():
            if profile.distribution == "release_asset":
                if variant.size_bytes >= GITHUB_RELEASE_ASSET_MAX_BYTES:
                    raise ManifestError(
                        f"Variant '{pname}/{vname}' ({variant.size_bytes} bytes) exceeds "
                        f"GitHub Release per-asset limit ({GITHUB_RELEASE_ASSET_MAX_BYTES} bytes); "
                        "mark profile distribution='rebuild_only' or reduce window size",
                        details={
                            "profile": pname,
                            "variant": vname,
                            "size_bytes": variant.size_bytes,
                            "max_bytes": GITHUB_RELEASE_ASSET_MAX_BYTES,
                        },
                    )
                if not variant.release_asset_url:
                    raise ManifestError(
                        f"Variant '{pname}/{vname}' has distribution='release_asset' "
                        "but is missing 'release_asset_url'"
                    )
                if not variant.release_asset_url.endswith(f"/{variant.filename}"):
                    raise ManifestError(
                        f"Variant '{pname}/{vname}' release_asset_url "
                        f"{variant.release_asset_url!r} must end with '/{variant.filename}'"
                    )
            elif profile.distribution == "rebuild_only" and variant.release_asset_url is not None:
                raise ManifestError(
                    f"Variant '{pname}/{vname}' has distribution='rebuild_only' "
                    "and must not set 'release_asset_url'"
                )
            if variant.ordering.mode == "sorted" and not variant.ordering.keys:
                raise ManifestError(
                    f"Variant '{pname}/{vname}' has mode='sorted' with empty sort keys"
                )
            for key in variant.ordering.keys:
                if key.column not in schema_col_set:
                    raise ManifestError(
                        f"Variant '{pname}/{vname}' sort key {key.column!r} not in schema"
                    )
            if variant.boundary_stats.key_column not in schema_col_set:
                raise ManifestError(
                    f"Variant '{pname}/{vname}' boundary_stats key_column "
                    f"{variant.boundary_stats.key_column!r} not in schema"
                )
            if variant.boundary_stats.row_count != variant.row_count:
                raise ManifestError(
                    f"Variant '{pname}/{vname}' boundary_stats.row_count "
                    f"({variant.boundary_stats.row_count}) != variant.row_count ({variant.row_count})"
                )


def load_manifest(
    path: Path, expected_manifest_digest: str | None = None
) -> tuple[DatasetManifest, str]:
    """Load, parse, validate, and optionally digest-pin a manifest JSON file."""
    if not path.is_file():
        raise ManifestError(
            f"Manifest file not found: {path}",
            reason_code=ReasonCode.INVALID_MANIFEST,
            details={"path": str(path)},
        )
    try:
        raw = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ManifestError(
            f"Failed to parse manifest JSON {path}: {exc}",
            details={"path": str(path)},
        ) from exc

    digest = canonical_manifest_digest(raw)
    if expected_manifest_digest is not None:
        expected = expected_manifest_digest.strip().lower()
        if digest != expected:
            raise ManifestDigestMismatchError(
                f"Manifest digest mismatch for {path}: expected {expected}, got {digest}",
                details={
                    "path": str(path),
                    "expected_manifest_digest": expected,
                    "actual_manifest_digest": digest,
                },
            )
    manifest = DatasetManifest.from_dict(raw)
    return manifest, digest


def load_snapshot(snapshot_dir: Path) -> tuple[SnapshotIndex, str]:
    """Load and parse ``snapshot.json`` inside a snapshot directory."""
    index_path = snapshot_dir / "snapshot.json"
    if not index_path.is_file():
        raise ManifestError(
            f"Snapshot index not found: {index_path}",
            details={"snapshot_dir": str(snapshot_dir)},
        )
    try:
        raw = json.loads(index_path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ManifestError(f"Failed to parse snapshot index {index_path}: {exc}") from exc

    d = _require_dict(raw, "snapshot")
    _reject_unknown_keys(d, _SNAPSHOT_INDEX_KEYS, "snapshot")
    version = d.get("manifest_version")
    if version != 1:
        raise ManifestError(f"Unsupported snapshot manifest_version {version!r}")
    snapshot_id = _require_non_empty_str(d.get("snapshot_id"), "snapshot.snapshot_id")
    if snapshot_id != snapshot_dir.name:
        raise ManifestError(
            f"Snapshot id {snapshot_id!r} does not match directory name {snapshot_dir.name!r}"
        )
    raw_datasets = d.get("datasets")
    if not isinstance(raw_datasets, list) or not raw_datasets:
        raise ManifestError("Field 'snapshot.datasets' must be a non-empty list")
    entries: list[SnapshotEntry] = []
    seen_ids: set[str] = set()
    for i, item in enumerate(raw_datasets):
        ed = _require_dict(item, f"snapshot.datasets[{i}]")
        _reject_unknown_keys(ed, _SNAPSHOT_ENTRY_KEYS, f"snapshot.datasets[{i}]")
        ds_id = _require_non_empty_str(ed.get("dataset_id"), f"snapshot.datasets[{i}].dataset_id")
        if ds_id in seen_ids:
            raise ManifestError(f"Duplicate dataset_id {ds_id!r} in snapshot {snapshot_id!r}")
        seen_ids.add(ds_id)
        entries.append(
            SnapshotEntry(
                dataset_id=ds_id,
                manifest_file=_require_non_empty_str(
                    ed.get("manifest_file"), f"snapshot.datasets[{i}].manifest_file"
                ),
                manifest_digest=_require_hex64(
                    ed.get("manifest_digest"), f"snapshot.datasets[{i}].manifest_digest"
                ),
            )
        )
    index = SnapshotIndex(
        snapshot_id=snapshot_id,
        manifest_version=version,
        created_at=_require_non_empty_str(d.get("created_at"), "snapshot.created_at"),
        datasets=tuple(entries),
    )
    return index, canonical_manifest_digest(raw)


def find_catalog_root(start: Path | None = None) -> Path:
    """Locate the catalog repository root containing ``manifests/snapshots``."""
    candidates = [start] if start is not None else [Path.cwd(), Path(__file__).resolve().parents[2]]
    for base in candidates:
        cur = base.resolve()
        for parent in (cur, *cur.parents):
            if (parent / "manifests" / "snapshots").is_dir():
                return parent
    raise ManifestError(
        "Could not locate catalog root containing 'manifests/snapshots'",
        details={"searched_from": [str(c) for c in candidates]},
    )


def list_snapshots(catalog_root: Path) -> list[str]:
    """Return sorted snapshot IDs under ``manifests/snapshots``."""
    snapshots_dir = catalog_root / "manifests" / "snapshots"
    if not snapshots_dir.is_dir():
        return []
    return sorted(
        p.name for p in snapshots_dir.iterdir() if p.is_dir() and (p / "snapshot.json").is_file()
    )


def resolve_manifest(
    catalog_root: Path,
    snapshot_id: str,
    dataset_id: str,
    expected_manifest_digest: str | None = None,
) -> tuple[DatasetManifest, str, Path]:
    """Resolve and validate a dataset manifest within a snapshot, verifying pinned digests."""
    snapshot_dir = catalog_root / "manifests" / "snapshots" / snapshot_id
    index, _ = load_snapshot(snapshot_dir)
    entry = next((e for e in index.datasets if e.dataset_id == dataset_id), None)
    if entry is None:
        raise ManifestError(
            f"Dataset {dataset_id!r} not found in snapshot {snapshot_id!r}",
            details={"snapshot_id": snapshot_id, "dataset_id": dataset_id},
        )
    manifest_path = (snapshot_dir / entry.manifest_file).resolve()
    if snapshot_dir.resolve() not in manifest_path.parents:
        raise ManifestError(
            f"Manifest path {entry.manifest_file!r} escapes snapshot directory {snapshot_dir}",
            details={"manifest_file": entry.manifest_file},
        )
    manifest, digest = load_manifest(manifest_path, expected_manifest_digest=entry.manifest_digest)
    if manifest.snapshot_id != snapshot_id:
        raise ManifestError(
            f"Manifest snapshot_id {manifest.snapshot_id!r} != index snapshot_id {snapshot_id!r}"
        )
    if manifest.dataset_id != dataset_id:
        raise ManifestError(
            f"Manifest dataset_id {manifest.dataset_id!r} != index dataset_id {dataset_id!r}"
        )
    if expected_manifest_digest is not None:
        expected = expected_manifest_digest.strip().lower()
        if digest != expected:
            raise ManifestDigestMismatchError(
                f"Caller-pinned manifest digest mismatch for {dataset_id}@{snapshot_id}: "
                f"expected {expected}, got {digest}",
                details={
                    "snapshot_id": snapshot_id,
                    "dataset_id": dataset_id,
                    "expected_manifest_digest": expected,
                    "actual_manifest_digest": digest,
                },
            )
    return manifest, digest, manifest_path


def validate_catalog(catalog_root: Path) -> dict[str, Any]:
    """Validate every snapshot index and dataset manifest under ``manifests/snapshots``."""
    snapshots = list_snapshots(catalog_root)
    if not snapshots:
        raise ManifestError(
            f"No snapshots found under {catalog_root / 'manifests' / 'snapshots'}",
            details={"catalog_root": str(catalog_root)},
        )
    summary_snapshots: list[dict[str, Any]] = []
    for snap_id in snapshots:
        snap_dir = catalog_root / "manifests" / "snapshots" / snap_id
        index, snap_digest = load_snapshot(snap_dir)
        datasets_out: list[dict[str, Any]] = []
        seen_release_filenames: dict[str, str] = {}
        for entry in index.datasets:
            manifest, digest, manifest_path = resolve_manifest(
                catalog_root,
                snap_id,
                entry.dataset_id,
                expected_manifest_digest=entry.manifest_digest,
            )
            for pname, profile in manifest.profiles.items():
                if profile.distribution != "release_asset":
                    continue
                for vname, variant in profile.variants.items():
                    owner = f"{manifest.dataset_id}/{pname}/{vname}"
                    if variant.filename in seen_release_filenames:
                        raise ManifestError(
                            f"Duplicate release asset filename {variant.filename!r} in snapshot "
                            f"{snap_id!r}: {seen_release_filenames[variant.filename]} and {owner}"
                        )
                    seen_release_filenames[variant.filename] = owner
            datasets_out.append(
                {
                    "dataset_id": manifest.dataset_id,
                    "manifest_file": entry.manifest_file,
                    "manifest_digest": digest,
                    "path": str(manifest_path.relative_to(catalog_root)),
                    "profiles": sorted(manifest.profiles.keys()),
                }
            )
        summary_snapshots.append(
            {
                "snapshot_id": snap_id,
                "snapshot_digest": snap_digest,
                "datasets": datasets_out,
            }
        )
    return {
        "status": "ok",
        "catalog_root": str(catalog_root),
        "snapshot_count": len(summary_snapshots),
        "snapshots": summary_snapshots,
    }


def validate_config_against_catalog(catalog_root: Path, config: CatalogConfig) -> None:
    """Validate ``skip_build_datasets`` and ``local_files`` keys against the catalog manifests."""
    if not config.local_files and not config.skip_build_datasets:
        return

    catalog_variants: dict[str, dict[str, set[str]]] = {}
    for snap_id in list_snapshots(catalog_root):
        snap_dir = catalog_root / "manifests" / "snapshots" / snap_id
        index, _ = load_snapshot(snap_dir)
        for entry in index.datasets:
            manifest, _, _ = resolve_manifest(
                catalog_root,
                snap_id,
                entry.dataset_id,
                expected_manifest_digest=entry.manifest_digest,
            )
            ds_profiles = catalog_variants.setdefault(manifest.dataset_id.lower(), {})
            for pname, profile in manifest.profiles.items():
                ds_profiles.setdefault(pname.lower(), set()).update(
                    vname.lower() for vname in profile.variants
                )

    def _details(extra: dict[str, Any]) -> dict[str, Any]:
        out: dict[str, Any] = {}
        if config.config_file_used is not None:
            out["config_file"] = str(config.config_file_used)
        out.update(extra)
        return out

    available_datasets = sorted(catalog_variants)
    for ds_id in sorted(config.skip_build_datasets):
        if ds_id not in catalog_variants:
            raise ManifestError(
                f"Unknown dataset {ds_id!r} in config 'skip_build_datasets' "
                f"(available: {available_datasets})",
                details=_details(
                    {
                        "field": "skip_build_datasets",
                        "dataset_id": ds_id,
                        "available_datasets": available_datasets,
                    }
                ),
            )

    for ds_id, prof_name, var_name in sorted(config.local_files or {}):
        if ds_id not in catalog_variants:
            raise ManifestError(
                f"Unknown dataset {ds_id!r} in config 'local_files' "
                f"(available: {available_datasets})",
                details=_details(
                    {
                        "field": "local_files",
                        "dataset_id": ds_id,
                        "available_datasets": available_datasets,
                    }
                ),
            )
        ds_profiles = catalog_variants[ds_id]
        if prof_name not in ds_profiles:
            available_profiles = sorted(ds_profiles)
            raise ManifestError(
                f"Unknown profile {prof_name!r} for dataset {ds_id!r} in config 'local_files' "
                f"(available: {available_profiles})",
                details=_details(
                    {
                        "field": f"local_files.{ds_id}",
                        "dataset_id": ds_id,
                        "profile": prof_name,
                        "available_profiles": available_profiles,
                    }
                ),
            )
        available_variants = sorted(ds_profiles[prof_name])
        if var_name not in ds_profiles[prof_name]:
            raise ManifestError(
                f"Unknown variant {var_name!r} for {ds_id}/{prof_name} in config 'local_files' "
                f"(available: {available_variants})",
                details=_details(
                    {
                        "field": f"local_files.{ds_id}.{prof_name}",
                        "dataset_id": ds_id,
                        "profile": prof_name,
                        "variant": var_name,
                        "available_variants": available_variants,
                    }
                ),
            )


def build_release_metadata(catalog_root: Path, snapshot_id: str) -> dict[str, Any]:
    """Build a deterministic metadata summary for a GitHub Release snapshot.

    Contains source URLs, pinned source digests, tool versions, anonymization
    declarations, profile distribution tiers, and expected Parquet output
    SHA-256 / canonical digests plus GitHub Release asset URLs.
    """
    snap_dir = catalog_root / "manifests" / "snapshots" / snapshot_id
    index, snap_digest = load_snapshot(snap_dir)
    datasets_out: list[dict[str, Any]] = []
    has_release_assets = False
    for entry in index.datasets:
        manifest, digest, _ = resolve_manifest(
            catalog_root,
            snapshot_id,
            entry.dataset_id,
            expected_manifest_digest=entry.manifest_digest,
        )
        parquet_outputs: dict[str, dict[str, Any]] = {}
        for pname in sorted(manifest.profiles):
            profile = manifest.profiles[pname]
            if profile.distribution == "release_asset":
                has_release_assets = True
            parquet_outputs[pname] = {
                "tier": profile.tier,
                "distribution": profile.distribution,
                "variants": {
                    vname: {
                        "filename": v.filename,
                        "release_asset_url": v.release_asset_url,
                        "row_count": v.row_count,
                        "row_groups": v.row_groups,
                        "size_bytes": v.size_bytes,
                        "file_sha256": v.file_sha256,
                        "row_order_digest": v.row_order_digest,
                        "row_multiset_digest": v.row_multiset_digest,
                    }
                    for vname, v in sorted(profile.variants.items())
                },
            }
        ds_entry: dict[str, Any] = {
            "dataset_id": manifest.dataset_id,
            "manifest_file": entry.manifest_file,
            "manifest_digest": digest,
            "tool_versions": dict(sorted(manifest.tool_versions.items())),
            "sources": [
                {
                    "source_id": s.source_id,
                    "filename": s.filename,
                    "url": s.url,
                    "revision": s.revision,
                    "size_bytes": s.size_bytes,
                    "sha256": s.sha256,
                    "format": s.format,
                    "source_timestamp": s.source_timestamp,
                }
                for s in manifest.sources
            ],
            "parquet_outputs": parquet_outputs,
        }
        if manifest.anonymization is not None:
            ds_entry["anonymization"] = manifest.anonymization.to_dict()
        datasets_out.append(ds_entry)
    return {
        "manifest_version": index.manifest_version,
        "snapshot_id": index.snapshot_id,
        "snapshot_digest": snap_digest,
        "created_at": index.created_at,
        "release_policy": (
            "release_assets_and_metadata" if has_release_assets else "metadata_only"
        ),
        "max_asset_bytes": GITHUB_RELEASE_ASSET_MAX_BYTES,
        "datasets": datasets_out,
    }


def export_release_bundle(
    catalog_root: Path,
    snapshot_id: str,
    out_dir: Path,
    *,
    cache_dir: Path | None = None,
    include_assets: bool = False,
) -> dict[str, Any]:
    """Export release metadata (and optionally verified ``release_asset`` Parquet files).

    Always exports ``snapshot.json``, dataset manifests, ``release-metadata.json``,
    and ``SHA256SUMS.txt``. When ``include_assets=True``, verifies and copies
    only profiles marked ``distribution == "release_asset"`` (strictly enforcing
    the 2 GiB GitHub Release asset limit) and records ``rebuild_only`` profiles
    under ``skipped_rebuild_only``.
    """
    if include_assets and cache_dir is None:
        raise ManifestError("cache_dir is required when include_assets=True")

    snap_dir = catalog_root / "manifests" / "snapshots" / snapshot_id
    index, snap_digest = load_snapshot(snap_dir)
    metadata = build_release_metadata(catalog_root, snapshot_id)

    out_dir.mkdir(parents=True, exist_ok=True)
    exported_names: list[str] = []
    exported_assets: list[str] = []
    skipped_rebuild_only: list[str] = []

    snap_dst = out_dir / "snapshot.json"
    shutil.copy2(snap_dir / "snapshot.json", snap_dst)
    exported_names.append(snap_dst.name)

    for entry in index.datasets:
        manifest, digest, manifest_path = resolve_manifest(
            catalog_root,
            snapshot_id,
            entry.dataset_id,
            expected_manifest_digest=entry.manifest_digest,
        )
        dst_path = out_dir / Path(entry.manifest_file).name
        shutil.copy2(manifest_path, dst_path)
        exported_names.append(dst_path.name)

        if include_assets:
            assert cache_dir is not None
            from ltseq_datasets.prepare import prepared_variant_path

            for pname in sorted(manifest.profiles):
                profile = manifest.profiles[pname]
                if profile.distribution != "release_asset":
                    for vname in sorted(profile.variants):
                        skipped_rebuild_only.append(f"{manifest.dataset_id}/{pname}/{vname}")
                    continue
                for vname in sorted(profile.variants):
                    variant = profile.variants[vname]
                    src_asset = prepared_variant_path(cache_dir, manifest, digest, pname, variant)
                    if not src_asset.is_file():
                        raise CacheMissingOfflineError(
                            f"Release asset missing from cache for "
                            f"{manifest.dataset_id}/{pname}/{vname}: {src_asset}",
                            details={
                                "dataset_id": manifest.dataset_id,
                                "profile": pname,
                                "variant": vname,
                                "expected_cache_path": str(src_asset),
                            },
                        )
                    actual_sha, actual_size = sha256_file(src_asset)
                    if actual_size != variant.size_bytes or actual_sha != variant.file_sha256:
                        raise CorruptedCacheError(
                            f"Release asset cache mismatch for "
                            f"{manifest.dataset_id}/{pname}/{vname} at {src_asset}: "
                            f"expected ({variant.size_bytes} bytes, sha256={variant.file_sha256}), "
                            f"got ({actual_size} bytes, sha256={actual_sha})",
                            details={
                                "dataset_id": manifest.dataset_id,
                                "profile": pname,
                                "variant": vname,
                                "path": str(src_asset),
                            },
                        )
                    if actual_size >= GITHUB_RELEASE_ASSET_MAX_BYTES:
                        raise ManifestError(
                            f"Release asset {variant.filename!r} ({actual_size} bytes) exceeds "
                            f"GitHub Release 2 GiB limit ({GITHUB_RELEASE_ASSET_MAX_BYTES} bytes)"
                        )
                    dst_asset = out_dir / variant.filename
                    shutil.copy2(src_asset, dst_asset)
                    exported_names.append(dst_asset.name)
                    exported_assets.append(dst_asset.name)

    meta_path = out_dir / "release-metadata.json"
    meta_path.write_text(json.dumps(metadata, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    exported_names.append(meta_path.name)

    # Write SHA256SUMS.txt covering all exported files in deterministic order.
    sums_lines: list[str] = []
    files_info: list[dict[str, Any]] = []
    for name in sorted(set(exported_names)):
        fpath = out_dir / name
        digest_hex, size = sha256_file(fpath)
        sums_lines.append(f"{digest_hex}  {name}")
        files_info.append({"filename": name, "size_bytes": size, "sha256": digest_hex})

    sums_path = out_dir / "SHA256SUMS.txt"
    sums_path.write_text("\n".join(sums_lines) + "\n", encoding="utf-8")
    sums_digest, sums_size = sha256_file(sums_path)
    files_info.append({"filename": sums_path.name, "size_bytes": sums_size, "sha256": sums_digest})

    return {
        "status": "ok",
        "release_policy": ("release_assets_and_metadata" if include_assets else "metadata_only"),
        "contains_data_files": bool(exported_assets),
        "snapshot_id": index.snapshot_id,
        "snapshot_digest": snap_digest,
        "out_dir": str(out_dir),
        "exported_assets": exported_assets,
        "skipped_rebuild_only": skipped_rebuild_only,
        "files": files_info,
    }
