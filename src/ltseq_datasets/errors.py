"""Structured errors and machine-readable reason codes for dataset operations."""

from __future__ import annotations

from enum import StrEnum
from typing import Any


class ReasonCode(StrEnum):
    """Machine-readable failure codes reported to callers (e.g. LTSeq #599)."""

    MANIFEST_DIGEST_MISMATCH = "MANIFEST_DIGEST_MISMATCH"
    COMMIT_MISMATCH = "COMMIT_MISMATCH"
    INVALID_MANIFEST = "INVALID_MANIFEST"
    CORRUPTED_CACHE = "CORRUPTED_CACHE"
    UPSTREAM_BYTES_CHANGED = "UPSTREAM_BYTES_CHANGED"
    SOURCE_UNAVAILABLE = "SOURCE_UNAVAILABLE"
    CACHE_MISSING_OFFLINE = "CACHE_MISSING_OFFLINE"
    OUTPUT_DIGEST_MISMATCH = "OUTPUT_DIGEST_MISMATCH"
    ORDER_VIOLATION = "ORDER_VIOLATION"
    ROW_MEMBERSHIP_MISMATCH = "ROW_MEMBERSHIP_MISMATCH"
    SCHEMA_MISMATCH = "SCHEMA_MISMATCH"


class DatasetCatalogError(Exception):
    """Base error for missing, invalid, corrupted, or mismatched dataset inputs."""

    reason_code: ReasonCode
    status: str = "missing_data"
    suppress_comparison: bool = True

    def __init__(
        self,
        message: str,
        *,
        reason_code: ReasonCode | None = None,
        status: str | None = None,
        details: dict[str, Any] | None = None,
    ) -> None:
        super().__init__(message)
        if reason_code is not None:
            self.reason_code = reason_code
        if status is not None:
            self.status = status
        self.details: dict[str, Any] = details or {}

    def to_dict(self) -> dict[str, Any]:
        return {
            "status": self.status,
            "suppress_comparison": self.suppress_comparison,
            "reason_code": self.reason_code.value,
            "message": str(self),
            "details": self.details,
        }


class ManifestError(DatasetCatalogError):
    reason_code = ReasonCode.INVALID_MANIFEST
    status = "error"


class ManifestDigestMismatchError(DatasetCatalogError):
    reason_code = ReasonCode.MANIFEST_DIGEST_MISMATCH
    status = "missing_data"


class CorruptedCacheError(DatasetCatalogError):
    reason_code = ReasonCode.CORRUPTED_CACHE
    status = "missing_data"


class UpstreamBytesChangedError(DatasetCatalogError):
    reason_code = ReasonCode.UPSTREAM_BYTES_CHANGED
    status = "missing_data"


class SourceUnavailableError(DatasetCatalogError):
    reason_code = ReasonCode.SOURCE_UNAVAILABLE
    status = "missing_data"


class CacheMissingOfflineError(DatasetCatalogError):
    reason_code = ReasonCode.CACHE_MISSING_OFFLINE
    status = "missing_data"


class VerificationError(DatasetCatalogError):
    reason_code = ReasonCode.OUTPUT_DIGEST_MISMATCH
    status = "missing_data"


class OrderViolationError(DatasetCatalogError):
    reason_code = ReasonCode.ORDER_VIOLATION
    status = "missing_data"


class RowMembershipMismatchError(DatasetCatalogError):
    reason_code = ReasonCode.ROW_MEMBERSHIP_MISMATCH
    status = "missing_data"


class SchemaMismatchError(DatasetCatalogError):
    reason_code = ReasonCode.SCHEMA_MISMATCH
    status = "missing_data"
