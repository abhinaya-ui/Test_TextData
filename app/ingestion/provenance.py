"""Immutable provenance and license metadata helpers."""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

PROCESSING_VERSION = "dataset-prep-v1"

@dataclass(frozen=True)
class LicenseDecision:
    license_name: str | None
    verified: bool
    eligible: bool
    status: str
    reason: str | None = None

def validate_license(license_name: str | None, *, allowlist: set[str] | None = None,
                     restricted: set[str] | None = None) -> LicenseDecision:
    value = license_name.strip() if isinstance(license_name, str) and license_name.strip() else None
    allowed = allowlist if allowlist is not None else set()
    restricted = restricted or set()
    if value is None:
        return LicenseDecision(None, False, False, "unknown", "license not provided")
    if value.casefold() in {item.casefold() for item in restricted}:
        return LicenseDecision(value, True, False, "restricted", "license is restricted")
    if not allowed:
        return LicenseDecision(value, False, False, "unverified", "no allowlist configured")
    verified = value.casefold() in {item.casefold() for item in allowed}
    return LicenseDecision(value, verified, verified, "allowed" if verified else "unknown",
                           None if verified else "license is not allowlisted")

def build_provenance(*, filename: str, document_id: str, sha256: str, domain_id: str,
                     source_metadata: dict[str, Any] | None = None,
                     language: str | None = None, script: str | None = None,
                     extraction_method: str | None = None, ocr_status: str | None = None,
                     quality_score: float | None = None) -> dict[str, Any]:
    source = dict(source_metadata or {})
    collection_date = source.get("collection_date") or datetime.now(timezone.utc).date().isoformat()
    return {
        "original_filename": filename, "source_url": source.get("source_url"),
        "publisher": source.get("publisher"), "license": source.get("license"),
        "license_verification_status": source.get("license_verification_status", "unknown"),
        "license_eligible": source.get("license_eligible", False),
        "collection_date": collection_date, "crawl_date": source.get("crawl_date"),
        "document_hash": sha256, "original_document_id": document_id,
        "domain_id": domain_id, "language": language, "script": script,
        "extraction_method": extraction_method, "ocr_status": ocr_status,
        "quality_score": quality_score, "processing_version": PROCESSING_VERSION,
        "source_kind": source.get("source_kind"),
    }
