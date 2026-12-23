"""Deterministic document-level dataset splitting."""
from __future__ import annotations
import hashlib

def assign_split(document_id: str, *, group_id: str | None = None,
                 validation_ratio: float = 0.1, seed: int = 0) -> str:
    if not 0 <= validation_ratio < 1:
        raise ValueError("validation_ratio must be in [0, 1)")
    digest = hashlib.sha256(f"{seed}:{group_id or document_id}".encode()).digest()
    bucket = int.from_bytes(digest[:8], "big") / 2**64
    return "validation" if bucket < validation_ratio else "train"

def split_documents(document_ids: list[str], *, validation_ratio: float = 0.1, seed: int = 0) -> dict[str, list[str]]:
    result = {"train": [], "validation": []}
    for document_id in sorted(set(document_ids)):
        result[assign_split(document_id, validation_ratio=validation_ratio, seed=seed)].append(document_id)
    return result
