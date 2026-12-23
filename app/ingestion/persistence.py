"""Batch sentence persistence with provenance-preserving deduplication."""

from __future__ import annotations

import hashlib
from dataclasses import dataclass

from app.core.config import get_settings
from app.core.parquet_store import store, normalize_language
from app.core.metrics import metrics
from app.core.state import client, claim_deduplication, commit_deduplication_claim
from app.ingestion.deduplication import (dedup_scope_key, minhash_signature,
                                         near_duplicate_similarity, stable_id)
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

    token = stable_id("sentence-write", *(row["record_id"] for row in prepared))
    domain = prepared[0]["domain_id"]
    exact_candidates = [row for row in prepared if settings.deduplicate_short_sentences
                        or len(row["normalized_sentence"].split()) >= minimum_words]
    # 1. Claim ownership (pending). 2. Write canonical rows. 3. Commit claims.
    with metrics.timed("stage.deduplication_seconds", domain_id=domain):
        exact_owners, claims = _claim_exact(exact_candidates)

    unique_rows, duplicates = [], []
    for row in prepared:
        owner = exact_owners.get(row["record_id"])
        if owner is not None and owner != row["record_id"]:
            duplicates.append((row, owner))
            continue
        row["deduplication_status"] = "canonical"
        unique_rows.append(row)

    with metrics.timed("stage.persistence_seconds", domain_id=domain):
        if unique_rows:
            write_id = stable_id("canonical-write", *(row["record_id"] for row in unique_rows))
            store.append("sentences", unique_rows, name=f"sentences-{write_id}")
        for key, claim_token, record_id in claims:
            commit_deduplication_claim(key, claim_token=claim_token, record_id=record_id)

    near_owners: dict[str, tuple[str | None, float]] = {}
    if settings.near_duplicate_detection:
        candidate_ids = {row["record_id"] for row in exact_candidates}
        with metrics.timed("stage.near_duplicate_seconds", domain_id=domain):
            near_owners = _claim_near([row for row in unique_rows if row["record_id"] in candidate_ids])

    local = {row["record_id"]: row for row in prepared}
    duplicate_rows = [_reference(row, owner, _duplicate_strategy(row, local.get(owner, {})))
                      for row, owner in duplicates]
    near_rows = []
    for row in unique_rows:
        near_owner, similarity = near_owners.get(row["record_id"], (None, 0.0))
        if near_owner is not None and near_owner != row["record_id"]:
            near_rows.append(_reference(row, near_owner, "near_duplicate_sentence",
                                        similarity_score=similarity,
                                        similarity_method="multi_bucket_minhash",
                                        model_version="dedup-minhash-v1"))

    with metrics.timed("stage.persistence_seconds", domain_id=domain):
        store.append("duplicates", duplicate_rows, name=f"batch-{token}")
        store.append("near_duplicates", near_rows, name=f"batch-{token}")
    metrics.increment("duplicate_sentences", len(duplicate_rows), domain_id=domain)
    metrics.increment("near_duplicate_sentences", len(near_rows), domain_id=domain)
    return PersistenceCounts(len(prepared), len(unique_rows), len(duplicate_rows), len(near_rows))


def persist_page(page: dict) -> int:
    """Commit one page record before its sentence checkpoint advances."""
    record = {
        "record_id": stable_id("page", page["document_id"], page["page_id"]),
        "page_id": page.get("page_id"), "document_id": page.get("document_id"),
        "batch_id": page.get("batch_id"), "processing_job_id": page.get("processing_job_id"),
        "domain_id": page.get("domain_id"), "language": normalize_language(page.get("language")),
        "page_number": page.get("page_number"), "section_index": page.get("section_index"),
        "status": page.get("status"), "text_source": page.get("extraction_source"),
        "raw_text": page.get("raw_extracted_text") or page.get("raw_text"),
        "normalized_text": page.get("normalized_text"), "extracted_text": page.get("extracted_text"),
        "extraction_method": page.get("extraction_method"),
        "ocr_confidence": page.get("extraction_confidence"),
        "quality_score": page.get("quality_score"),
        "error": page.get("error_reason") or page.get("error"),
        "excluded_sentence_count": int((page.get("language_stats") or {}).get("strict_excluded_sentences", 0)),
        "provenance": page.get("provenance", {}),
        "source_lineage": {"document_id": page.get("document_id"),
                           "page_id": page.get("page_id"),
                           "processing_job_id": page.get("processing_job_id")},
        "processing_version": page.get("processing_version"),
        "_partition_scope": "batches" if page.get("batch_id") else "documents",
    }
    return store.append("pages", [record], name=f"page-{record['record_id']}")


def _record(batch: dict, row: dict) -> dict:
    page_id = batch["page_id"]
    paragraph_id = row["paragraph_id"]
    sentence_index = row["sentence_index"]
    record_id = stable_id("sentence", batch["document_id"], batch.get("batch_id"), page_id,
                          paragraph_id, sentence_index)
    return {
        "record_id": record_id, "document_id": batch["document_id"],
        "processing_job_id": batch.get("processing_job_id"),
        "domain_id": batch["domain_id"], "batch_id": batch.get("batch_id"),
        "page_id": page_id, "page_number": batch["page_number"],
        "paragraph_index": _chunk_index(paragraph_id), "sentence_index": sentence_index,
        "section_index": row.get("section_index"), "sentence_id": row.get("sentence_id"),
        # Sentence-level ``language`` is authoritative. ``detected_languages``
        # can describe code-switching and must remain metadata, not a physical
        # partition selector.
        "language": normalize_language(row.get("language") or row.get("detected_languages")),
        "language_confidence": row.get("language_confidence"),
        "script": row.get("script"),
        "language_detection_method": row.get("language_detection_method"),
        "language_model_version": row.get("language_model_version"), "language_status": row.get("language_status"),
        "script_confidence": row.get("script_confidence"), "script_method": row.get("script_method"),
        "script_model_version": row.get("script_model_version"), "script_status": row.get("script_status"),
        "sentence": row.get("sentence_text", row.get("text", "")),
        "word_count": row.get("word_count", len(row.get("normalized_sentence", "").split())),
        "code_switching": row.get("code_switching", False),
        "code_switching_confidence": row.get("code_switching_confidence"),
        "code_switching_method": row.get("code_switching_method"),
        "code_switching_model_version": row.get("code_switching_model_version"),
        "code_switching_status": row.get("code_switching_status"),
        "detected_languages": row.get("detected_languages", []),
        "sentiment": row.get("sentiment", "neutral"),
        "sentiment_score": row.get("sentiment_score", 0.0),
        "sentiment_confidence": row.get("sentiment_confidence"), "sentiment_method": row.get("sentiment_method"),
        "sentiment_model_version": row.get("sentiment_model_version"), "sentiment_status": row.get("sentiment_status"),
        "tone": row.get("tone", "unknown"),
        "tone_confidence": row.get("tone_confidence"), "tone_method": row.get("tone_method"),
        "tone_model_version": row.get("tone_model_version"), "tone_status": row.get("tone_status"),
        "gender": row.get("gender", "none"),
        "gender_representation": row.get("gender_representation", "unknown"),
        "gender_confidence": row.get("gender_confidence"), "gender_method": row.get("gender_method"),
        "gender_model_version": row.get("gender_model_version"), "gender_status": row.get("gender_status"),
        "pos_tags": row.get("pos_tags", []),
        "pos_tagging_method": row.get("pos_tagging_method", "none"),
        "pos_confidence": row.get("pos_confidence"), "pos_model_version": row.get("pos_model_version"),
        "pos_status": row.get("pos_status"), "entity_confidence": row.get("entity_confidence"),
        "entity_method": row.get("entity_method"), "entity_model_version": row.get("entity_model_version"),
        "entity_status": row.get("entity_status"),
        "entities": row.get("entities", []),
        "token_count": row.get("token_count", row.get("word_count")),
        "word_count_method": row.get("word_count_method"), "word_count_confidence": row.get("word_count_confidence"),
        "word_count_status": row.get("word_count_status"),
        "quality_method": row.get("quality_method"), "quality_model_version": row.get("quality_model_version"),
        "quality_status": row.get("quality_status"), "topic": row.get("topic"),
        "topic_confidence": row.get("topic_confidence"), "topic_method": row.get("topic_method"),
        "topic_model_version": row.get("topic_model_version"), "topic_status": row.get("topic_status"),
        "toxicity": row.get("toxicity"), "toxicity_confidence": row.get("toxicity_confidence"),
        "toxicity_method": row.get("toxicity_method"), "toxicity_model_version": row.get("toxicity_model_version"),
        "toxicity_status": row.get("toxicity_status"), "pii_detected": row.get("pii_detected"),
        "pii_counts": row.get("pii_counts", {}), "pii_confidence": row.get("pii_confidence"),
        "pii_method": row.get("pii_method"), "pii_model_version": row.get("pii_model_version"),
        "pii_status": row.get("pii_status"),
        "provenance": row.get("provenance", {}),
        "quality_score": row.get("quality_score", batch.get("quality_score")),
        "processing_version": row.get("processing_version", batch.get("processing_version")),
        "pii_redacted": row.get("pii_redacted", False),
        "pii_redaction_counts": row.get("pii_redaction_counts", {}),
        "deduplication_status": "candidate",
        "split": assign_split(batch["document_id"], group_id=(
                               (batch.get("provenance") or {}).get("duplicate_group_id")
                               or row.get("content_hash") or row.get("normalized_sentence")),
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
        "_partition_scope": "batches" if batch.get("batch_id") else "documents",
    }


def _claim_exact(rows: list[dict]) -> tuple[dict[str, str | None], list[tuple[str, str, str]]]:
    """Return each row's owner and the claims to commit after the durable write."""
    owners: dict[str, str | None] = {}
    claims: list[tuple[str, str, str]] = []
    unverified: list[tuple[str, str, str, str]] = []
    settings = get_settings()
    scope = getattr(settings, "dedup_scope", "global")
    batch_ids = {row["record_id"] for row in rows}
    for row in rows:
        record_id = row["record_id"]
        digest = dedup_scope_key(scope, digest=row["content_hash"], document_id=row["document_id"],
                                 batch_id=row.get("batch_id"), language=row.get("language"),
                                 domain_id=row.get("domain_id"))
        key = _claim_key("exact", digest)
        acquired, current = claim_deduplication(
            key, record_id=record_id, scope=scope, digest=row["content_hash"],
            ttl_seconds=getattr(settings, "dedup_claim_ttl_seconds", 300),
        )
        current = current or {}
        owner = current.get("record_id")
        token = current.get("claim_token")
        if acquired or owner == record_id:
            # New claim, or a retry of this same occurrence.
            owners[record_id] = record_id
            if token and current.get("state") != "committed":
                claims.append((key, token, record_id))
        elif owner and (current.get("state") == "committed" or owner in batch_ids):
            owners[record_id] = owner
        elif owner:
            unverified.append((record_id, owner, key, token))
        else:
            owners[record_id] = None
    if unverified:
        # Rare case (another worker is mid-write): check all of them in one scan.
        missing = set(store.missing_record_ids("sentences", [item[1] for item in unverified]))
        for record_id, owner, key, token in unverified:
            owners[record_id] = None if owner in missing else owner
            if owner not in missing and token:
                claims.append((key, token, owner))
    return owners, claims


def rebuild_exact_dedup_indexes(redis_client=None, *, dataset: str = "sentences") -> dict:
    """Reconstruct committed ownership only from visible Parquet rows/manifests."""
    connection = redis_client or client()
    rebuilt = 0
    skipped = 0
    settings = get_settings()
    for row in store.iter_rows(dataset):
        digest = row.get("content_hash") or _sha256(row.get("normalized_sentence", ""))
        if not digest or not row.get("record_id"):
            skipped += 1
            continue
        scope = getattr(settings, "dedup_scope", "global")
        scoped = dedup_scope_key(scope, digest=digest, document_id=row.get("document_id"),
                                 batch_id=row.get("batch_id"), language=row.get("language"),
                                 domain_id=row.get("domain_id"))
        key = _claim_key("exact", scoped)
        value = {"state": "committed", "record_id": row["record_id"], "scope": scope,
                 "digest": digest, "reconciled_at": __import__("datetime").datetime.now(
                     __import__("datetime").timezone.utc).isoformat()}
        if connection.set(key, __import__("json").dumps(value), nx=True):
            rebuilt += 1
    return {"dataset": dataset, "rebuilt": rebuilt, "skipped": skipped,
            "source": "committed_parquet_manifests"}


def _claim_near(rows: list[dict]) -> dict[str, tuple[str | None, float]]:
    if not rows:
        return {}
    connection = client()
    settings = get_settings()
    prepared_keys: list[tuple[dict, list[tuple[str, str]]]] = []
    lookup_commands: list[tuple[str, str]] = []
    for row in rows:
        scope = getattr(settings, "dedup_scope", "global")
        values = minhash_signature(row["normalized_sentence"], permutations=16)
        keys: list[tuple[str, str]] = []
        for band in range(4):
            bucket = ":".join(str(value) for value in values[band * 4:(band + 1) * 4])
            key = _claim_key("near", dedup_scope_key(scope, digest=bucket,
                document_id=row["document_id"], batch_id=row.get("batch_id"),
                language=row.get("language"), domain_id=row.get("domain_id")))
            keys.append((key, bucket))
            lookup_commands.append((key, bucket))
        prepared_keys.append((row, keys))

    # One Redis round trip for all candidate lookups, followed by one batched
    # insertion pass for buckets not yet owned. The previous implementation
    # performed up to eight network calls per sentence.
    with connection.pipeline() as pipe:
        for key, bucket in lookup_commands:
            pipe.hget(key, bucket)
        lookup_results = pipe.execute()
    cursor = 0
    results = []
    missing_buckets: list[tuple[str, str, str]] = []
    for row, keys in prepared_keys:
        candidates = []
        for key, bucket in keys:
            existing = lookup_results[cursor]
            cursor += 1
            if existing:
                candidates.append(existing)
            else:
                missing_buckets.append((key, bucket, row["record_id"]))
        results.append(candidates[0] if candidates else None)
    if missing_buckets:
        with connection.pipeline() as pipe:
            for key, bucket, record_id in missing_buckets:
                pipe.hsetnx(key, bucket, record_id)
            pipe.execute()
    threshold = settings.near_duplicate_similarity_threshold
    text_key = _claim_key("near-text", "all")
    local_text = {row["record_id"]: row["normalized_sentence"] for row in rows}
    wanted = sorted({owner for owner in results if owner and owner not in local_text})
    with connection.pipeline() as pipe:
        for record_id, text in local_text.items():
            pipe.hset(text_key, record_id, text)
        for owner in wanted:
            pipe.hget(text_key, owner)
        replies = pipe.execute()
    stored = dict(zip(wanted, replies[len(local_text):]))
    owners: dict[str, tuple[str | None, float]] = {}
    for row, owner in zip(rows, results):
        text = local_text.get(owner) or stored.get(owner) if owner else None
        if owner and owner != row["record_id"] and text:
            similarity = near_duplicate_similarity(row["normalized_sentence"], text)
            owners[row["record_id"]] = (owner, similarity) if similarity >= threshold else (None, 0.0)
        else:
            owners[row["record_id"]] = (None, 0.0)
    return owners


def _reference(row: dict, owner: str, duplicate_type: str, *, similarity_score: float | None = None,
               similarity_method: str | None = None, model_version: str | None = None) -> dict:
    return {
        "duplicate_id": stable_id("duplicate", row["record_id"], duplicate_type),
        "canonical_record_id": owner, "original_record_id": row["record_id"],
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
        "dedup_scope": getattr(get_settings(), "dedup_scope", "global"),
        "ownership_status": "committed", "similarity_score": similarity_score,
        "similarity_method": similarity_method, "similarity_model_version": model_version,
        "source_lineage": row.get("source_lineage", {}),
        "_partition_scope": row.get("_partition_scope", "documents"),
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


def _claim_key(kind: str, digest: str) -> str:
    return f"pdf-ingestion:dedup:v2:{_sha1(str(store.root.resolve()))[:8]}:{kind}:{digest}"


def _duplicate_strategy(row: dict, canonical: dict) -> str:
    source_type = row.get("file_format") or ""
    if source_type in {"html", "crawl", "website", "wikipedia"}:
        return "repeated_crawl_content" if source_type in {"crawl", "website", "wikipedia"} else "repeated_website_boilerplate"
    first = str(row.get("extraction_method") or "").lower()
    second = str(canonical.get("extraction_method") or "").lower()
    if (("ocr" in first and "native" in second) or ("native" in first and "ocr" in second)):
        return "duplicate_ocr_native_extraction"
    return "exact_normalized_sentence"


def _sha1(value: str) -> str:
    return hashlib.sha1(value.encode("utf-8", "surrogatepass")).hexdigest()


def _sha256(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8", "surrogatepass")).hexdigest()


def _chunk_index(identifier: str) -> int:
    try:
        return int(identifier.rsplit("_", 1)[-1])
    except (AttributeError, ValueError) as exc:
        raise ValueError(f"Invalid paragraph identifier: {identifier!r}") from exc