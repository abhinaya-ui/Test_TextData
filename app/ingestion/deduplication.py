"""Stable sentence hashing and duplicate classification."""

from __future__ import annotations

import hashlib
import re
from pathlib import Path
from typing import Iterable

from app.ingestion.languages import normalize_unicode_text
from app.ingestion.normalization import normalize_text


def normalize_for_hash(text: str) -> str:
    # Preserve case and punctuation: initial deduplication is exact matching
    # after safe whitespace/Unicode normalization, not semantic similarity.
    return " ".join(normalize_text(normalize_unicode_text(text)).split())


def content_hash(text: str) -> str:
    return hashlib.sha256(normalize_for_hash(text).encode("utf-8")).hexdigest()


DEDUP_STRATEGIES = {
    "document_binary": "exact_binary_document",
    "sentence_exact": "exact_normalized_sentence",
    "sentence_near": "near_duplicate_sentence",
    "website_boilerplate": "repeated_website_boilerplate",
    "ocr_native": "duplicate_ocr_native_extraction",
    "crawl_content": "repeated_crawl_content",
    "image_binary": "exact_binary_image",
}


def binary_hash(value: bytes | str | Path) -> str:
    """Hash binary source content without normalizing or decoding it."""
    digest = hashlib.sha256()
    if isinstance(value, (str, Path)):
        with Path(value).open("rb") as stream:
            for chunk in iter(lambda: stream.read(1024 * 1024), b""):
                digest.update(chunk)
    else:
        digest.update(value)
    return digest.hexdigest()


def dedup_scope_key(scope: str, *, digest: str, document_id: str | None = None,
                    batch_id: str | None = None, language: str | None = None,
                    domain_id: str | None = None) -> str:
    if scope not in {"within_document", "within_batch", "within_language", "within_domain", "global"}:
        raise ValueError(f"Unsupported deduplication scope: {scope}")
    prefix = {
        "within_document": document_id, "within_batch": batch_id,
        "within_language": language, "within_domain": domain_id, "global": "global",
    }[scope]
    return f"{scope}:{prefix or 'unknown'}:{digest}"


def near_duplicate_signature(text: str) -> str:
    """Create a candidate-only signature; never use it as an exact key."""
    tokens = re.findall(r"\w+", normalize_for_hash(text).casefold(), flags=re.UNICODE)
    return hashlib.sha256(" ".join(sorted(tokens)).encode("utf-8")).hexdigest()

def minhash_signature(text: str, *, permutations: int = 64, shingle_size: int = 3) -> tuple[int, ...]:
    """Deterministic token-shingle MinHash suitable for scalable candidate lookup."""
    tokens = re.findall(r"\w+", normalize_for_hash(text).casefold(), flags=re.UNICODE)
    shingles = {" ".join(tokens[index:index + shingle_size]) for index in range(max(0, len(tokens) - shingle_size + 1))}
    if not shingles:
        return tuple([2**64 - 1] * permutations)
    values = [int.from_bytes(hashlib.sha256(shingle.encode("utf-8")).digest()[:8], "big") for shingle in shingles]
    return tuple(min((value + index * 0x9E3779B185EBCA87) & (2**64 - 1) for value in values)
                 for index in range(permutations))

def minhash_similarity(first: Iterable[int], second: Iterable[int]) -> float:
    left, right = tuple(first), tuple(second)
    if len(left) != len(right) or not left:
        return 0.0
    return sum(a == b for a, b in zip(left, right)) / len(left)

def near_duplicate_similarity(first_text: str, second_text: str, *, minimum_words: int = 5) -> float:
    first_tokens = re.findall(r"\w+", normalize_for_hash(first_text), flags=re.UNICODE)
    second_tokens = re.findall(r"\w+", normalize_for_hash(second_text), flags=re.UNICODE)
    if min(len(first_tokens), len(second_tokens)) < minimum_words:
        return 0.0
    return minhash_similarity(minhash_signature(first_text), minhash_signature(second_text))


def stable_id(kind: str, *parts: object, length: int = 32) -> str:
    """Deterministic identifier for retry-safe source-addressed records."""
    payload = "\x1f".join([kind, *("" if part is None else str(part) for part in parts)])
    return hashlib.sha256(payload.encode("utf-8", "surrogatepass")).hexdigest()[:length]
