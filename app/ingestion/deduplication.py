"""Stable sentence hashing and duplicate classification."""

from __future__ import annotations

import hashlib
import re
from typing import Iterable

from app.ingestion.languages import normalize_unicode_text
from app.ingestion.normalization import normalize_text


def normalize_for_hash(text: str) -> str:
    # Preserve case and punctuation: initial deduplication is exact matching
    # after safe whitespace/Unicode normalization, not semantic similarity.
    return " ".join(normalize_text(normalize_unicode_text(text)).split())


def content_hash(text: str) -> str:
    return hashlib.sha256(normalize_for_hash(text).encode("utf-8")).hexdigest()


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
