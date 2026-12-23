"""Document processing pipeline for Redis state and Parquet datasets."""

from __future__ import annotations

import asyncio
import logging
import time

from app.core.config import get_settings, resolve_storage_path
from app.core.object_storage import materialize_source, is_remote_uri
from app.core.domains import get_domain_config
from app.core.state import append_error, get, now, update
from app.ingestion.assets import extract_assets
from app.ingestion.visual_assets import persist_structured_tables
from app.ingestion.extraction import TextExtractionService
from app.ingestion.persistence import persist_page, persist_sentence_batches
from app.ingestion.text_pipeline import process_text
from app.ingestion.normalization_pipeline import CleaningPolicy, clean_text
from app.ingestion.pii import redact_pii
from app.ingestion.quality import score_text
from app.ingestion.provenance import PROCESSING_VERSION
from app.core.metrics import metrics
from app.workers.errors import classify_exception, safe_error_message
from app.workers.job_control import update_checkpoint, update_stage

logger = logging.getLogger(__name__)


async def process_document(job_id: str):
    job = get("job", job_id)
    if not job or job.get("status") != "processing":
        return {"job_id": job_id, "status": "not_processing"}
    document_id = job["document_id"]
    document = get("document", document_id)
    if not document:
        update("job", job_id, status="failed", stage="failed", error="Document record not found", completed_at=now())
        return {"job_id": job_id, "status": "failed"}

    update("document", document_id, status="processing")
    document_started = time.perf_counter()
    document_success = False
    document_outcome = "failed"
    source_temp_path = None
    metrics.increment("documents_started", domain_id=document.get("domain_id"))
    update_stage(job_id, "ingestion", "completed")
    update_stage(job_id, "extraction", "running")
    domain_config = get_domain_config(document["domain_id"])
    update("job", job_id, domain_metadata=domain_config.metadata())
    try:
        if is_remote_uri(document.get("file_path", "")):
            source_temp_path = await asyncio.to_thread(materialize_source, document["file_path"])
            document = {**document, "file_path": str(source_temp_path)}
        with metrics.timed("stage.extraction_seconds", domain_id=document.get("domain_id")):
            parsed = await asyncio.to_thread(
                TextExtractionService(ocr_enabled=bool(get_settings().ocr_enabled)).parse_sections,
                document_id, resolve_storage_path(document["file_path"]), source_filename=document["filename"],
                mime_type=document.get("mime_type"),
                language=(document.get("metadata") or {}).get("language"),
            )
        if parsed.extraction_status == "failed":
            raise RuntimeError("; ".join(parsed.extraction_errors) or "Document extraction failed")
        update_stage(job_id, "extraction", "completed")
        total_sentences = unique_sentences = duplicate_sentences = 0
        near_duplicate_sentences = 0
        processed_sections = 0
        pending_batches: list[dict] = []
        pending_sentence_count = 0
        pending_section_ids: list[int] = []
        quality_previous = document.get("quality_summary") or {}
        quality_sentence_count = int(quality_previous.get("sentence_count", 0) or 0)
        quality_word_count = int(quality_previous.get("word_count", 0) or 0)
        code_switching_count = int(quality_previous.get("code_switching_sentence_count", 0) or 0)
        sentiment_counts: dict[str, int] = dict(quality_previous.get("sentiment_counts") or {})
        tone_counts: dict[str, int] = dict(quality_previous.get("tone_counts") or {})
        quality_scores: list[float] = []
        failed_section_ids = set(document.get("failed_page_ids") or [])
        skipped_section_ids = set(document.get("skipped_page_ids") or [])
        page_errors: list[dict] = []
        checkpoint = (get("job", job_id) or {}).get("checkpoint") or {}
        completed_sections = {int(value) for value in checkpoint.get("completed_sections", [])}
        document_counts = document
        total_sentences = int(document_counts.get("total_sentences", 0) or 0)
        unique_sentences = int(document_counts.get("unique_sentences", 0) or 0)
        duplicate_sentences = int(document_counts.get("duplicate_sentences", 0) or 0)
        near_duplicate_sentences = int(document_counts.get("near_duplicate_sentences", 0) or 0)
        total_lines = int(document_counts.get("total_lines", 0) or 0)
        excluded_sentence_count = int(document_counts.get("excluded_sentence_count", 0) or 0)

        async def flush_sentence_batches() -> None:
            nonlocal total_sentences, unique_sentences, duplicate_sentences
            nonlocal near_duplicate_sentences, pending_sentence_count
            if not pending_batches:
                return
            update_stage(job_id, "deduplication", "running")
            update_stage(job_id, "persistence", "running")
            try:
                counts = await asyncio.to_thread(persist_sentence_batches, list(pending_batches))
            except Exception as exc:
                info = classify_exception(exc)
                message = safe_error_message(exc)
                update_stage(job_id, "deduplication", "failed", error=message, error_code=info.code)
                update_stage(job_id, "persistence", "failed", error=message, error_code=info.code)
                raise
            total_sentences += counts.total_sentences
            unique_sentences += counts.unique_sentences
            duplicate_sentences += counts.duplicate_sentences
            near_duplicate_sentences += counts.near_duplicate_sentences
            pending_batches.clear()
            pending_sentence_count = 0
            completed_sections.update(pending_section_ids)
            pending_section_ids.clear()
            update_checkpoint(job_id, completed_sections=sorted(completed_sections))
            update_stage(job_id, "deduplication", "completed")
            update_stage(job_id, "persistence", "completed")
            update("document", document_id, status="processing",
                   total_sentences=total_sentences, unique_sentences=unique_sentences,
                   duplicate_sentences=duplicate_sentences,
                   near_duplicate_sentences=near_duplicate_sentences,
                   total_lines=total_lines,
                   completed_pages=len(completed_sections), failed_pages=len(failed_section_ids),
                   failed_page_ids=sorted(failed_section_ids), skipped_page_ids=sorted(skipped_section_ids))

        # Mark the stage before consuming parser iterators. Some parsers
        # annotate sections lazily, so waiting until inside the loop can leave
        # a long-running job incorrectly reported as "extraction completed /
        # normalization pending".
        update_stage(job_id, "normalization", "running")
        for section in parsed.sections:
            processed_sections += 1
            if section.section_index in completed_sections:
                continue
            section_started = time.perf_counter()
            page_number = section.page_number or section.section_index
            section_lines = len((section.raw_text or section.extracted_text).splitlines())
            total_lines += section_lines
            metrics.increment("pages_processed", domain_id=document.get("domain_id"))
            metrics.increment("lines_processed", section_lines, domain_id=document.get("domain_id"))
            page_id = f"{document_id}-section-{section.section_index}"
            normalization_error = None
            try:
                update_stage(job_id, "normalization", "running")
                with metrics.timed("stage.normalization_seconds", domain_id=document.get("domain_id")):
                    cleaning = clean_text(
                        section.extracted_text,
                        source_format=document.get("source_type"),
                        extraction_method=section.metadata.get("extraction_method")
                        or section.metadata.get("extraction_source"),
                        language_hint=(document.get("metadata") or {}).get("language"),
                        language_mode=(document.get("metadata") or {}).get("language_mode", "auto"),
                        policy=CleaningPolicy(
                            pii_redaction=False,
                            accepted_threshold=get_settings().quality_accepted_threshold,
                            warning_threshold=get_settings().quality_warning_threshold,
                            quarantine_threshold=get_settings().quality_quarantine_threshold,
                        ),
                        context=document.setdefault("normalization_context", {}),
                        source_lineage={"document_id": document_id,
                                        "page_id": f"{document_id}-section-{section.section_index}",
                                        "legacy_font_suspected": bool(
                                            (section.metadata.get("legacy_font") or {}).get("suspected"))},
                    )
                    validation, normalized = cleaning.validation, cleaning.normalized_text
            except Exception as exc:
                normalization_error = exc
                validation, normalized = None, ""
            page = {
                "page_id": page_id, "document_id": document_id,
                "batch_id": document.get("batch_id"),
                "processing_job_id": job_id,
                "domain_id": document["domain_id"],
                "domain_metadata": domain_config.metadata(),
                "page_number": page_number, "section_index": section.section_index,
                "status": ("completed" if validation.valid else validation.status)
                if validation is not None else "normalization_failed",
                "language": None, "extracted_text": section.extracted_text,
                "raw_extracted_text": section.raw_text or section.extracted_text,
                "extraction_source": section.metadata.get("extraction_source"),
                "extraction_method": section.metadata.get("extraction_method"),
                "extraction_confidence": section.metadata.get("ocr_confidence")
                if section.metadata.get("extraction_source") == "ocr"
                else section.metadata.get("native_confidence"),
                "quality": section.metadata.get("quality", {}),
                "quality_warnings": section.metadata.get("quality", {}).get("warnings", []),
                "tables": section.tables,
                "normalized_text": normalized, "sentence_count": 0,
                "processing_version": PROCESSING_VERSION,
                "provenance": document.get("provenance", {}),
                "normalization_version": "text-cleaning-v1",
                "transformations_applied": cleaning.audit().get("transformations_applied", [])
                if normalization_error is None else [],
                "removed_content_counts": cleaning.audit().get("removed_content_counts", {})
                if normalization_error is None else {},
                "validation_status": cleaning.validation_status if normalization_error is None else "normalization_failed",
                "normalization_quality_score": cleaning.quality_score if normalization_error is None else 0.0,
                "quality_reasons": list(cleaning.quality_reasons) if normalization_error is None else [],
                "processing_eligibility": cleaning.processing_eligibility if normalization_error is None else "rejected",
                "source_lineage": cleaning.source_lineage if normalization_error is None else {"document_id": document_id},
            }
            # Parser-produced tables are committed independently of sentence
            # validity, so a failed OCR/NLP page cannot erase structured data.
            persist_structured_tables(document, section.tables, page_number)
            pii_result = redact_pii(normalized, enabled=get_settings().pii_redaction_enabled)
            normalized = pii_result.text
            page["normalized_text"] = normalized
            page["pii_redacted"] = pii_result.redacted
            page["pii_redaction_counts"] = pii_result.counts
            page["quality_score"] = score_text(normalized, ocr_confidence=page.get("extraction_confidence"))
            quality_scores.append(float(page["quality_score"].get("overall", 0.0)))
            metrics.observe("quality_score_distribution", float(page["quality_score"].get("overall", 0.0)),
                            domain_id=document.get("domain_id"), file_format=document.get("source_type"))
            if any("garbled" in warning or "replacement" in warning for warning in page["quality_warnings"]):
                metrics.increment("garbled_text_rejections", domain_id=document.get("domain_id"))
            if normalization_error is not None:
                page["quality_warnings"] = [*page["quality_warnings"], str(normalization_error)]
                page.update(status="failed", error_reason=safe_error_message(normalization_error),
                            error_category=classify_exception(normalization_error).kind,
                            retry_eligible=True,
                            processing_duration_ms=round((time.perf_counter() - section_started) * 1000, 2))
                update_stage(job_id, "normalization", "failed",
                             error=safe_error_message(normalization_error),
                             error_code=classify_exception(normalization_error).code)
                failed_section_ids.add(section.section_index)
                page_errors.append({"page_id": page_id, "reason": page["error_reason"],
                                    "category": page["error_category"]})
                persist_page(page)
                continue
            if cleaning.processing_eligibility in {"quarantined", "rejected"}:
                page["status"] = cleaning.processing_eligibility
                page["error_reason"] = "; ".join(cleaning.quality_reasons) or "quality policy denied processing"
                page["error_category"] = "quality_policy"
                page["retry_eligible"] = False
                page["processing_duration_ms"] = round((time.perf_counter() - section_started) * 1000, 2)
                skipped_section_ids.add(section.section_index)
                persist_page(page)
                continue
            update_stage(job_id, "normalization", "completed")
            if section.extraction_status == "failed":
                metrics.increment("extraction_failures", domain_id=document.get("domain_id"),
                                  file_format=document.get("source_type"))
                page["status"] = "failed"
                page["error_reason"] = "; ".join(section.extraction_errors) or "Page extraction failed"
                page["error_category"] = "page_extraction"
                page["retry_eligible"] = True
                page["processing_duration_ms"] = round((time.perf_counter() - section_started) * 1000, 2)
                failed_section_ids.add(section.section_index)
                page_errors.append({"page_id": page_id, "reason": page["error_reason"],
                                    "category": page["error_category"]})
                persist_page(page)
                continue
            if validation is None or not validation.valid:
                page["status"] = "skipped" if validation and validation.status in {"empty", "whitespace_only"} else "failed"
                page["error_reason"] = "; ".join(validation.errors if validation else ("Normalization failed",))
                page["error_category"] = "empty_content" if page["status"] == "skipped" else "invalid_text"
                page["retry_eligible"] = page["status"] == "failed"
                page["processing_duration_ms"] = round((time.perf_counter() - section_started) * 1000, 2)
                target = skipped_section_ids if page["status"] == "skipped" else failed_section_ids
                target.add(section.section_index)
                if page["status"] == "failed":
                    page_errors.append({"page_id": page_id, "reason": page["error_reason"],
                                        "category": page["error_category"]})
                persist_page(page)
                continue
            try:
                update_stage(job_id, "segmentation", "running")
                with metrics.timed("stage.segmentation_seconds", domain_id=document.get("domain_id")):
                    sentences = process_text(
                        normalized, document_id,
                        domain_config.default_language,
                        domain_id=document["domain_id"], source_filename=document["filename"],
                        page_number=page_number, section_index=section.section_index,
                        page_id=page_id, processing_job_id=job_id,
                        extraction_method=section.metadata.get("extraction_method")
                        or section.metadata.get("extraction_source"),
                        provenance=document.get("provenance", {}),
                        pii_redacted=bool(page.get("pii_redacted")),
                        pii_redaction_counts=page.get("pii_redaction_counts", {}),
                        language_mode=(document.get("metadata") or {}).get("language_mode", "auto"),
                        language_hint=(document.get("metadata") or {}).get("language"),
                        language_stats=page.setdefault("language_stats", {}),
                    )
                    excluded_sentence_count += int((page.get("language_stats") or {}).get(
                        "strict_excluded_sentences", 0))
            except Exception as exc:
                page["status"] = "text_processing_failed"
                page["quality_warnings"] = [*page["quality_warnings"], str(exc)]
                update_stage(job_id, "segmentation", "failed",
                             error=safe_error_message(exc), error_code=classify_exception(exc).code)
                failed_section_ids.add(section.section_index)
                page["error_reason"] = safe_error_message(exc)
                page["error_category"] = classify_exception(exc).kind
                page["retry_eligible"] = True
                page["processing_duration_ms"] = round((time.perf_counter() - section_started) * 1000, 2)
                page_errors.append({"page_id": page_id, "reason": page["error_reason"],
                                    "category": page["error_category"]})
                persist_page(page)
                continue
            update_stage(job_id, "segmentation", "completed")
            if section.extraction_errors:
                page["status"] = "completed_with_warnings"
                page["quality_warnings"] = [*page["quality_warnings"], *section.extraction_errors]
            page["sentence_count"] = len(sentences)
            detected_languages = {sentence.get("language") for sentence in sentences if sentence.get("language")}
            # A page may contain several sentence languages. Keep that fact in
            # sentence metadata, but choose a deterministic physical page
            # partition using the ingestion hint or the first detected language.
            requested_language = (document.get("metadata") or {}).get("language")
            page["language"] = (requested_language or
                                (sorted(detected_languages)[0] if detected_languages else None))
            page["processing_duration_ms"] = round((time.perf_counter() - section_started) * 1000, 2)
            page["error_reason"] = None
            page["error_category"] = None
            page["retry_eligible"] = False
            persist_page(page)
            failed_section_ids.discard(section.section_index)
            skipped_section_ids.discard(section.section_index)
            quality_sentence_count += len(sentences)
            quality_word_count += sum(int(sentence.get("word_count") or 0) for sentence in sentences)
            code_switching_count += sum(bool(sentence.get("code_switching")) for sentence in sentences)
            for sentence in sentences:
                sentiment = sentence.get("sentiment", "neutral")
                tone = sentence.get("tone", "Calm")
                sentiment_counts[sentiment] = sentiment_counts.get(sentiment, 0) + 1
                tone_counts[tone] = tone_counts.get(tone, 0) + 1
            pending_batches.append({
                "document_id": document_id, "batch_id": document.get("batch_id"),
                "domain_id": document["domain_id"], "page_id": page_id,
                "page_number": page_number, "source_filename": document["filename"],
                "source_type": document.get("source_type"), "sentences": sentences,
                "processing_job_id": job_id,
                "extraction_method": section.metadata.get("extraction_method")
                or section.metadata.get("extraction_source"),
                "provenance": document.get("provenance", {}),
                "processing_version": PROCESSING_VERSION,
                "quality_score": page.get("quality_score"),
            })
            pending_sentence_count += len(sentences)
            for sentence in sentences:
                metrics.increment("sentences_processed", language=sentence.get("language"),
                                  domain_id=document.get("domain_id"))
                metrics.increment("language_detected", language=sentence.get("language"), domain_id=document.get("domain_id"))
                metrics.increment("script_detected", script=sentence.get("script"), domain_id=document.get("domain_id"))
                if not sentence.get("language"):
                    metrics.increment("unknown_language", domain_id=document.get("domain_id"))
            pending_section_ids.append(section.section_index)
            if pending_sentence_count >= max(1, get_settings().persistence_batch_size):
                await flush_sentence_batches()
        await flush_sentence_batches()
        if document.get("source_type") in {"pdf", "image", "docx", "pptx", "html"}:
            update_stage(job_id, "artifacts", "running")
            try:
                with metrics.timed("stage.table_and_artifact_seconds", domain_id=document.get("domain_id")):
                    await asyncio.to_thread(extract_assets, document)
            except Exception as exc:
                logger.error("Table/image extraction failed: %s", document_id)
                append_error(document.get("batch_id"), {"document_id": document_id, "job_id": job_id,
                             "stage": "tables_and_images", "message": str(exc), "created_at": now()})
                update_stage(job_id, "artifacts", "failed", error=safe_error_message(exc),
                             error_code=classify_exception(exc).code)
                raise
            else:
                update_stage(job_id, "artifacts", "completed")
        else:
            update_stage(job_id, "artifacts", "skipped")
        document_status = "partially_completed" if parsed.extraction_errors or failed_section_ids or skipped_section_ids else "completed"
        job_status = "completed_with_errors" if document_status == "partially_completed" else "completed"
        quality_warnings = []
        if quality_sentence_count < 4:
            quality_warnings.append(
                f"Document contains {quality_sentence_count} sentence(s); minimum recommended is 4"
            )
        quality_summary = {
            "minimum_sentence_count": 4,
            "sentence_count": quality_sentence_count,
            "meets_minimum_sentence_count": quality_sentence_count >= 4,
            "word_count": quality_word_count,
            "code_switching_sentence_count": code_switching_count,
            "sentiment_counts": sentiment_counts,
            "tone_counts": tone_counts,
            "raw_text_available": True,
            "normalized_text_available": True,
            "warnings": quality_warnings,
            "overall_score": round(sum(quality_scores) / len(quality_scores), 4) if quality_scores else 0.0,
            "strict_excluded_sentence_count": excluded_sentence_count,
        }
        metrics.increment("successful_pages", len(completed_sections), domain_id=document.get("domain_id"))
        metrics.increment("failed_pages", len(failed_section_ids), domain_id=document.get("domain_id"))
        if document_status == "partially_completed":
            metrics.increment("partially_completed_documents", domain_id=document.get("domain_id"))
        provenance = dict(document.get("provenance", {}))
        provenance["processing_version"] = PROCESSING_VERSION
        provenance["quality_score"] = quality_summary["overall_score"]
        update("document", document_id, status=document_status, total_pages=processed_sections,
               total_sentences=total_sentences, unique_sentences=unique_sentences,
               duplicate_sentences=duplicate_sentences,
               near_duplicate_sentences=near_duplicate_sentences,
               total_lines=total_lines,
               excluded_sentence_count=excluded_sentence_count,
               completed_pages=len(completed_sections), failed_pages=len(failed_section_ids),
               failed_page_ids=sorted(failed_section_ids), skipped_page_ids=sorted(skipped_section_ids),
               page_errors=page_errors, quality_summary=quality_summary,
               quality_warnings=quality_warnings, processing_version=PROCESSING_VERSION,
               provenance=provenance)
        update("job", job_id, status=job_status, stage="completed", stage_status="completed",
               completed_at=now(), worker_id=None)
        document_outcome = job_status
        document_success = job_status == "completed"
        return {"job_id": job_id, "document_id": document_id, "status": job_status,
                "total_sentences": total_sentences, "unique_sentences": unique_sentences,
                "duplicate_sentences": duplicate_sentences,
                "near_duplicate_sentences": near_duplicate_sentences}
    except Exception as exc:
        info = classify_exception(exc)
        message = safe_error_message(exc)
        current_stage = (get("job", job_id) or {}).get("stage")
        logger.error("Document processing failed: %s", message, extra={
            "job_id": job_id, "document_id": document_id,
            "stage": current_stage or "processing", "error_code": info.code,
            "error_kind": info.kind,
        })
        if current_stage in {"ingestion", "extraction", "normalization", "segmentation",
                             "deduplication", "persistence", "artifacts"}:
            update_stage(job_id, current_stage, "failed", error=message, error_code=info.code)
        append_error(document.get("batch_id"), {"document_id": document_id, "job_id": job_id,
                                                "stage": current_stage or "processing",
                                                "error_code": info.code, "error_kind": info.kind,
                                                "message": message,
                                                "created_at": now()})
        # Re-raise so the worker can retry the job.
        raise
    finally:
        elapsed = time.perf_counter() - document_started
        metrics.observe("document_processing_seconds", elapsed, success=document_success,
                        domain_id=document.get("domain_id"), file_format=document.get("source_type"))
        if document_success:
            metrics.increment("documents_completed", domain_id=document.get("domain_id"))
        elif document_outcome == "completed_with_errors":
            metrics.increment("documents_completed_with_errors", domain_id=document.get("domain_id"))
        else:
            metrics.increment("documents_failed", domain_id=document.get("domain_id"))
        metrics.set_gauge("last_document_lines_per_second",
                          (total_lines / elapsed) if document_success and "total_lines" in locals() and elapsed else 0.0,
                          domain_id=document.get("domain_id"))
        metrics.set_gauge("last_document_pages_per_second",
                          (processed_sections / elapsed)
                          if document_success and "processed_sections" in locals() and elapsed else 0.0,
                          domain_id=document.get("domain_id"))
        metrics.set_gauge("last_document_documents_per_second",
                          1.0 / elapsed if document_success and elapsed else 0.0,
                          domain_id=document.get("domain_id"))
        if source_temp_path:
            source_temp_path.unlink(missing_ok=True)
