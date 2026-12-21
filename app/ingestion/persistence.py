"""Batch sentence persistence with provenance-preserving deduplication."""

from __future__ import annotations

import hashlib
from dataclasses import dataclass

from app.core.config import get_settings
from app.core.parquet_store import store
from app.core.metrics import metrics
from app.core.state import client
from app.ingestion.deduplication import minhash_signature, near_duplicate_similarity, near_duplicate_signature, stable_id
from app.ingestion.splits import assign_split


@dataclass(frozen=True)
class PersistenceCounts:
    total_sentences: int
    unique_sentences: int
    duplicate_sentences: int
    near_duplicate_sentences: int = 0


def persist_sentence_batch(*, document_id: str, batch_id: str | None,
                           domain_id: str, page_id: str, page_number: int,
                           source_filename: str, source_type: str | None,
                           sentences: list[dict], embeddings=None,
                           processing_job_id: str | None = None,
                           extraction_method: str | None = None) -> PersistenceCounts:
    return persist_sentence_batches([{
        "document_id": document_id, "batch_id": batch_id, "domain_id": domain_id,
        "page_id": page_id, "page_number": page_number,
        "source_filename": source_filename, "source_type": source_type,
        "sentences": sentences, "processing_job_id": processing_job_id,
        "extraction_method": extraction_method,
    }])


def persist_sentence_batches(batches: list[dict]) -> PersistenceCounts:
    """Deduplicate and write many pages with bounded Redis/Parquet operations.

    Exact duplicate claims are made in one Redis pipeline for the whole batch.
    Potential near-duplicates remain canonical sentence rows and are recorded
    separately; they are never removed automatically.
    """
    settings = get_settings()
    minimum_words = max(1, settings.dedup_min_words)
    prepared = [_record(batch, row)
                for batch in batches for row in (batch.get("sentences") or [])]
    if not prepared:
        return PersistenceCounts(0, 0, 0, 0)

    exact_candidates = [row for row in prepared if settings.deduplicate_short_sentences
                        or len(row["normalized_sentence"].split()) >= minimum_words]
    with metrics.timed("stage.deduplication_seconds", domain_id=prepared[0]["domain_id"]):
        exact_owners = _claim_exact(exact_candidates)
    near_owners: dict[str, str | None] = {}
    if settings.near_duplicate_detection:
        near_candidates = [row for row in exact_candidates
                           if exact_owners.get(row["record_id"]) is None]
        with metrics.timed("stage.near_duplicate_seconds", domain_id=prepared[0]["domain_id"]):
            near_owners = _claim_near(near_candidates)

    unique_rows, duplicate_rows, near_rows = [], [], []
    for row in prepared:
        owner = exact_owners.get(row["record_id"])
        if owner is not None and owner != row["record_id"]:
            duplicate_rows.append(_reference(row, owner, "exact"))
            continue
        unique_rows.append(row)
        row["deduplication_status"] = "canonical"
        near_owner = near_owners.get(row["record_id"])
        if near_owner is not None and near_owner != row["record_id"]:
            near_rows.append(_reference(row, near_owner, "potential_near_duplicate"))

    token = stable_id("sentence-write", *(row["record_id"] for row in prepared))
    with metrics.timed("stage.persistence_seconds", domain_id=prepared[0]["domain_id"]):
        store.append("sentences", unique_rows, name=f"batch-{token}")
        store.append("duplicates", duplicate_rows, name=f"batch-{token}")
        store.append("near_duplicates", near_rows, name=f"batch-{token}")
    metrics.increment("duplicate_sentences", len(duplicate_rows), domain_id=prepared[0]["domain_id"])
    metrics.increment("near_duplicate_sentences", len(near_rows), domain_id=prepared[0]["domain_id"])
    return PersistenceCounts(len(prepared), len(unique_rows), len(duplicate_rows), len(near_rows))


def _record(batch: dict, row: dict) -> dict:
    page_id = batch["page_id"]
    paragraph_id = row["paragraph_id"]
    sentence_index = row["sentence_index"]
    record_id = stable_id("sentence", batch["document_id"], page_id,
                          paragraph_id, sentence_index)
    return {
        "record_id": record_id, "document_id": batch["document_id"],
        "processing_job_id": batch.get("processing_job_id"),
        "domain_id": batch["domain_id"], "batch_id": batch.get("batch_id"),
        "page_id": page_id, "page_number": batch["page_number"],
        "paragraph_index": _chunk_index(paragraph_id), "sentence_index": sentence_index,
        "section_index": row.get("section_index"), "sentence_id": row.get("sentence_id"),
        "language": row.get("language"), "language_confidence": row.get("language_confidence"),
        "script": row.get("script"),
        "language_detection_method": row.get("language_detection_method"),
        "sentence": row.get("sentence_text", row.get("text", "")),
        "word_count": row.get("word_count", len(row.get("normalized_sentence", "").split())),
        "code_switching": row.get("code_switching", False),
        "detected_languages": row.get("detected_languages", []),
        "sentiment": row.get("sentiment", "neutral"),
        "sentiment_score": row.get("sentiment_score", 0.0),
        "tone": row.get("tone", "Calm"),
        "gender": row.get("gender", "none"),
        "gender_representation": row.get("gender_representation", "unknown"),
        "pos_tags": row.get("pos_tags", []),
        "pos_tagging_method": row.get("pos_tagging_method", "none"),
        "entities": row.get("entities", []),
        "provenance": row.get("provenance", {}),
        "quality_score": row.get("quality_score", batch.get("quality_score")),
        "processing_version": row.get("processing_version", batch.get("processing_version")),
        "pii_redacted": row.get("pii_redacted", False),
        "pii_redaction_counts": row.get("pii_redaction_counts", {}),
        "deduplication_status": "candidate",
        "split": assign_split(batch["document_id"],
                               validation_ratio=get_settings().dataset_validation_ratio,
                               seed=get_settings().dataset_split_seed),
        "normalized_sentence": row["normalized_sentence"],
        # Recompute from the persisted normalized value; callers cannot inject
        # an inconsistent hash and exact identity remains reproducible.
        "content_hash": _sha256(row["normalized_sentence"]),
        "source_filename": batch["source_filename"], "file_format": batch.get("source_type"),
        "extraction_method": batch.get("extraction_method") or row.get("extraction_method"),
        "source_lineage": {
            "document_id": batch["document_id"], "page_id": page_id,
            "page_number": batch["page_number"],
            "processing_job_id": batch.get("processing_job_id"),
            "provenance": batch.get("provenance", {}),
        },
    }


def _claim_exact(rows: list[dict]) -> dict[str, str | None]:
    if not rows:
        return {}
    key = _dedup_key(rows[0]["domain_id"], "exact")
    pipe = client().pipeline()
    for row in rows:
        pipe.hsetnx(key, row["content_hash"], row["record_id"])
        pipe.hget(key, row["content_hash"])
    results = pipe.execute()[1::2]
    return {row["record_id"]: owner for row, owner in zip(rows, results)}


def _claim_near(rows: list[dict]) -> dict[str, str | None]:
    if not rows:
        return {}
    key = _dedup_key(rows[0]["domain_id"], "near")
    pipe = client().pipeline()
    for row in rows:
        # The first four MinHash values form a deterministic LSH candidate
        # bucket. Short sentences are filtered before this function is called.
        bucket = ":".join(str(value) for value in minhash_signature(row["normalized_sentence"], permutations=8)[:4])
        pipe.hsetnx(key, bucket, row["record_id"])
        pipe.hget(key, bucket)
    results = pipe.execute()[1::2]
    threshold = get_settings().near_duplicate_similarity_threshold
    local_text = {row["record_id"]: row["normalized_sentence"] for row in rows}
    owners = {}
    for row, owner in zip(rows, results):
        if owner and owner != row["record_id"]:
            canonical = {"normalized_sentence": local_text[owner]} if owner in local_text else store.find("sentences", record_id=owner)
            similarity = near_duplicate_similarity(
                row["normalized_sentence"], (canonical or {}).get("normalized_sentence", ""),
            )
            owners[row["record_id"]] = owner if similarity >= threshold else None
        else:
            owners[row["record_id"]] = owner
    return owners


def _reference(row: dict, owner: str, duplicate_type: str) -> dict:
    return {
        "duplicate_id": stable_id("duplicate", row["record_id"], duplicate_type),
        "canonical_record_id": owner, "original_record_id": owner,
        "duplicate_type": duplicate_type, "record_id": row["record_id"],
        "document_id": row["document_id"], "processing_job_id": row.get("processing_job_id"),
        "batch_id": row.get("batch_id"), "domain_id": row["domain_id"],
        "page_id": row["page_id"], "page_number": row["page_number"],
        "sentence_index": row["sentence_index"], "sentence": row["sentence"],
        "normalized_sentence": row["normalized_sentence"],
        "sentence_hash": row["content_hash"], "source_filename": row["source_filename"],
        "language": row.get("language"),
        "extraction_method": row.get("extraction_method"),
        "deduplication_status": duplicate_type,
        "source_lineage": row.get("source_lineage", {}),
    }


def _dedup_key(domain_id: str, kind: str) -> str:
    scope = "global" if get_settings().dedup_cross_domain else domain_id
    key = f"pdf-ingestion:dedup:{_sha1(str(store.root.resolve()))[:8]}:{scope}:{kind}"
    connection = client()
    ready = f"{key}:ready"
    if not connection.exists(ready):
        pipe = connection.pipeline()
        pending = 0
        for row in store.iter_rows("sentences", domain_id=domain_id):
            field = (row.get("content_hash") or _sha256(row.get("normalized_sentence", ""))) \
                if kind == "exact" else ":".join(str(value) for value in minhash_signature(row.get("normalized_sentence", ""), permutations=8)[:4])
            pipe.hsetnx(key, field, row.get("record_id"))
            pending += 1
            if pending >= max(100, get_settings().persistence_batch_size):
                pipe.execute()
                pipe = connection.pipeline()
                pending = 0
        pipe.set(ready, "1")
        pipe.execute()
    return key


def _sha1(value: str) -> str:
    return hashlib.sha1(value.encode("utf-8", "surrogatepass")).hexdigest()


def _sha256(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8", "surrogatepass")).hexdigest()


def _chunk_index(identifier: str) -> int:
    try:
        return int(identifier.rsplit("_", 1)[-1])
    except (AttributeError, ValueError) as exc:
        raise ValueError(f"Invalid paragraph identifier: {identifier!r}") from exc
