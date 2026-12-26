"""Anonymous HTTPS source fetching with pinned SHA-256 verification and offline replay."""

from __future__ import annotations

import contextlib
import hashlib
import http.client
import os
import time
import urllib.error
import urllib.request
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from ltseq_datasets.errors import (
    CacheMissingOfflineError,
    CorruptedCacheError,
    ManifestError,
    SourceUnavailableError,
    UpstreamBytesChangedError,
)
from ltseq_datasets.hashing import sha256_file
from ltseq_datasets.manifest import SourceFileSpec, VariantSpec

USER_AGENT = "ltseq-benchmark-datasets/0.2.0"
_CHUNK_SIZE = 1024 * 1024
_RETRYABLE_HTTP_STATUS = frozenset({408, 429, 500, 502, 503, 504})


@dataclass(frozen=True)
class FetchResult:
    source_id: str
    path: Path
    size_bytes: int
    sha256: str
    from_cache: bool
    fetch_seconds: float
    verify_seconds: float

    def to_dict(self) -> dict[str, Any]:
        return {
            "source_id": self.source_id,
            "path": str(self.path),
            "size_bytes": self.size_bytes,
            "sha256": self.sha256,
            "from_cache": self.from_cache,
            "fetch_seconds": self.fetch_seconds,
            "verify_seconds": self.verify_seconds,
        }


def raw_cache_path(cache_dir: Path, source: SourceFileSpec) -> Path:
    """Return the content-addressed cache path for an upstream source file."""
    return cache_dir / "raw" / source.sha256[:2] / source.sha256 / source.filename


def _unlink_quietly(path: Path) -> None:
    with contextlib.suppress(OSError):
        path.unlink(missing_ok=True)


@dataclass(frozen=True)
class ReleaseFetchResult:
    variant: str
    url: str
    path: Path
    size_bytes: int
    sha256: str
    fetch_seconds: float

    def to_dict(self) -> dict[str, Any]:
        return {
            "variant": self.variant,
            "url": self.url,
            "path": str(self.path),
            "size_bytes": self.size_bytes,
            "sha256": self.sha256,
            "fetch_seconds": self.fetch_seconds,
        }


def _parse_content_length(value: str | None) -> int | None:
    if value is None:
        return None
    try:
        parsed = int(value.strip())
    except ValueError:
        return None
    return parsed if parsed >= 0 else None


def _stream_url_to_part(
    url: str,
    part: Path,
    *,
    timeout_seconds: float,
    unavailable_message_prefix: str,
    context_details: dict[str, Any],
    max_attempts: int = 4,
    retry_backoff_seconds: float = 1.0,
) -> tuple[str, int, float]:
    """Stream an HTTPS/HTTP resource into ``part``, retrying transient errors and truncations."""
    if max_attempts < 1:
        raise ValueError("max_attempts must be >= 1")
    if retry_backoff_seconds < 0:
        raise ValueError("retry_backoff_seconds must be >= 0")

    req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
    t_start = time.perf_counter()
    for attempt in range(1, max_attempts + 1):
        hasher = hashlib.sha256()
        received = 0
        declared_length: int | None = None
        try:
            with (
                urllib.request.urlopen(req, timeout=timeout_seconds) as resp,
                part.open("wb") as out,
            ):
                declared_length = _parse_content_length(resp.headers.get("Content-Length"))
                while True:
                    chunk = resp.read(_CHUNK_SIZE)
                    if not chunk:
                        break
                    out.write(chunk)
                    hasher.update(chunk)
                    received += len(chunk)
        except urllib.error.HTTPError as exc:
            _unlink_quietly(part)
            if exc.code in _RETRYABLE_HTTP_STATUS and attempt < max_attempts:
                if retry_backoff_seconds > 0:
                    time.sleep(retry_backoff_seconds * (2 ** (attempt - 1)))
                continue
            raise SourceUnavailableError(
                f"{unavailable_message_prefix}: {exc}",
                details={
                    **context_details,
                    "error": str(exc),
                    "status_code": exc.code,
                    "attempts": attempt,
                },
            ) from exc
        except (
            urllib.error.URLError,
            http.client.HTTPException,
            TimeoutError,
            OSError,
        ) as exc:
            _unlink_quietly(part)
            if attempt < max_attempts:
                if retry_backoff_seconds > 0:
                    time.sleep(retry_backoff_seconds * (2 ** (attempt - 1)))
                continue
            raise SourceUnavailableError(
                f"{unavailable_message_prefix}: {exc}",
                details={**context_details, "error": str(exc), "attempts": attempt},
            ) from exc

        if declared_length is not None and received < declared_length:
            _unlink_quietly(part)
            if attempt < max_attempts:
                if retry_backoff_seconds > 0:
                    time.sleep(retry_backoff_seconds * (2 ** (attempt - 1)))
                continue
            raise SourceUnavailableError(
                f"{unavailable_message_prefix}: truncated response "
                f"(received {received} of {declared_length} bytes)",
                details={
                    **context_details,
                    "declared_content_length": declared_length,
                    "received_bytes": received,
                    "attempts": attempt,
                },
            )
        return hasher.hexdigest(), received, time.perf_counter() - t_start

    raise AssertionError("unreachable")  # pragma: no cover


def fetch_release_asset(
    variant: VariantSpec,
    dest: Path,
    *,
    offline: bool = False,
    timeout_seconds: float = 120.0,
    max_attempts: int = 4,
    retry_backoff_seconds: float = 1.0,
) -> ReleaseFetchResult:
    """Download a prebuilt Parquet Release asset and verify pinned size + SHA-256."""
    if not variant.release_asset_url:
        raise ManifestError(
            f"Variant {variant.name!r} does not define release_asset_url",
            details={"variant": variant.name},
        )
    if offline:
        raise CacheMissingOfflineError(
            f"Prepared variant {variant.name!r} missing locally in offline mode: {dest}",
            details={
                "variant": variant.name,
                "expected_cache_path": str(dest),
                "release_asset_url": variant.release_asset_url,
                "expected_sha256": variant.file_sha256,
            },
        )

    dest.parent.mkdir(parents=True, exist_ok=True)
    part = dest.with_name(f"{dest.name}.part.{os.getpid()}")

    actual_sha, received, fetch_seconds = _stream_url_to_part(
        variant.release_asset_url,
        part,
        timeout_seconds=timeout_seconds,
        unavailable_message_prefix=(
            f"Release asset unavailable for {variant.name!r} at {variant.release_asset_url}"
        ),
        context_details={"variant": variant.name, "url": variant.release_asset_url},
        max_attempts=max_attempts,
        retry_backoff_seconds=retry_backoff_seconds,
    )

    if received != variant.size_bytes or actual_sha != variant.file_sha256:
        _unlink_quietly(part)
        raise UpstreamBytesChangedError(
            f"Release asset bytes mismatch for {variant.name!r} ({variant.release_asset_url}): "
            f"expected ({variant.size_bytes} bytes, sha256={variant.file_sha256}), "
            f"got ({received} bytes, sha256={actual_sha})",
            details={
                "variant": variant.name,
                "url": variant.release_asset_url,
                "expected_size_bytes": variant.size_bytes,
                "actual_size_bytes": received,
                "expected_sha256": variant.file_sha256,
                "actual_sha256": actual_sha,
            },
        )

    os.replace(part, dest)
    return ReleaseFetchResult(
        variant=variant.name,
        url=variant.release_asset_url,
        path=dest,
        size_bytes=received,
        sha256=actual_sha,
        fetch_seconds=fetch_seconds,
    )


def fetch_source(
    source: SourceFileSpec,
    cache_dir: Path,
    *,
    offline: bool = False,
    timeout_seconds: float = 60.0,
    max_attempts: int = 4,
    retry_backoff_seconds: float = 1.0,
) -> FetchResult:
    """Fetch (or verify cached) upstream source file.

    - If the cached file already exists, verify its byte size and SHA-256. Any
      mismatch raises :class:`CorruptedCacheError` without overwriting it.
    - If the cached file is missing and ``offline=True``, raises
      :class:`CacheMissingOfflineError`.
    - Otherwise streams the file from ``source.url`` into a temporary ``.part``
      file, hashes on the fly, verifies size and SHA-256, and atomically moves
      it into place. Any upstream mismatch deletes the temp file and raises
      :class:`UpstreamBytesChangedError`.
    """
    target = raw_cache_path(cache_dir, source)

    if target.exists():
        t0 = time.perf_counter()
        actual_sha, actual_size = sha256_file(target)
        verify_seconds = time.perf_counter() - t0
        if actual_size != source.size_bytes or actual_sha != source.sha256:
            raise CorruptedCacheError(
                f"Corrupted raw cache entry for {source.source_id!r} at {target}: "
                f"expected ({source.size_bytes} bytes, sha256={source.sha256}), "
                f"got ({actual_size} bytes, sha256={actual_sha})",
                details={
                    "source_id": source.source_id,
                    "path": str(target),
                    "expected_size_bytes": source.size_bytes,
                    "actual_size_bytes": actual_size,
                    "expected_sha256": source.sha256,
                    "actual_sha256": actual_sha,
                },
            )
        return FetchResult(
            source_id=source.source_id,
            path=target,
            size_bytes=actual_size,
            sha256=actual_sha,
            from_cache=True,
            fetch_seconds=0.0,
            verify_seconds=verify_seconds,
        )

    if offline:
        raise CacheMissingOfflineError(
            f"Raw cache missing for {source.source_id!r} in offline mode: {target}",
            details={
                "source_id": source.source_id,
                "expected_cache_path": str(target),
                "url": source.url,
                "expected_sha256": source.sha256,
            },
        )

    target.parent.mkdir(parents=True, exist_ok=True)
    part = target.with_name(f"{target.name}.part.{os.getpid()}")

    actual_sha, received, fetch_seconds = _stream_url_to_part(
        source.url,
        part,
        timeout_seconds=timeout_seconds,
        unavailable_message_prefix=f"Source {source.source_id!r} unavailable at {source.url}",
        context_details={"source_id": source.source_id, "url": source.url},
        max_attempts=max_attempts,
        retry_backoff_seconds=retry_backoff_seconds,
    )

    if received != source.size_bytes or actual_sha != source.sha256:
        _unlink_quietly(part)
        raise UpstreamBytesChangedError(
            f"Upstream bytes changed for {source.source_id!r} ({source.url}): "
            f"expected ({source.size_bytes} bytes, sha256={source.sha256}), "
            f"got ({received} bytes, sha256={actual_sha})",
            details={
                "source_id": source.source_id,
                "url": source.url,
                "expected_size_bytes": source.size_bytes,
                "actual_size_bytes": received,
                "expected_sha256": source.sha256,
                "actual_sha256": actual_sha,
            },
        )

    os.replace(part, target)
    return FetchResult(
        source_id=source.source_id,
        path=target,
        size_bytes=received,
        sha256=actual_sha,
        from_cache=False,
        fetch_seconds=fetch_seconds,
        verify_seconds=0.0,
    )
