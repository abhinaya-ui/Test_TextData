"""Failure classification for bounded ingestion retries."""

from __future__ import annotations

import re
from dataclasses import dataclass
from pathlib import Path


class PermanentProcessingError(RuntimeError):
    """The input or configuration must change before retrying can help."""


class TransientProcessingError(RuntimeError):
    """A service, worker, or temporary storage failure may recover."""


@dataclass(frozen=True)
class FailureInfo:
    kind: str
    code: str
    message: str
    retryable: bool


def classify_exception(exc: BaseException) -> FailureInfo:
    if isinstance(exc, PermanentProcessingError):
        return FailureInfo("permanent", "permanent_processing_error", str(exc), False)
    if isinstance(exc, FileNotFoundError):
        return FailureInfo("permanent", "source_file_missing", str(exc), False)
    if isinstance(exc, (ValueError, UnicodeError, FileNotFoundError)):
        return FailureInfo("permanent", "invalid_document_or_data", str(exc), False)
    if isinstance(exc, (TimeoutError, ConnectionError, OSError)):
        return FailureInfo("transient", "temporary_dependency_failure", str(exc), True)
    if isinstance(exc, TransientProcessingError):
        return FailureInfo("transient", "transient_processing_error", str(exc), True)
    # Unknown exceptions are retryable once because they may be worker/runtime
    # failures, but the global attempt limit prevents an infinite loop.
    return FailureInfo("unknown", "unexpected_processing_error", str(exc), True)


def safe_error_message(exc: BaseException) -> str:
    """Remove local paths and credentials before storing API-visible errors."""
    message = str(exc) or type(exc).__name__
    message = re.sub(r"(?i)(redis://|postgresql://|mysql://)[^\s]+", "<dependency>", message)
    message = re.sub(r"(?:[A-Za-z]:)?[/\\][^\s,;]+", "<path>", message)
    message = re.sub(r"\b(password|token|secret)\s*[=:]\s*[^\s]+", r"\1=<redacted>", message, flags=re.I)
    return f"{type(exc).__name__}: {message[:2000]}"
