from fastapi import APIRouter, HTTPException

from app.core.domains import require_supported_domain
from app.core.state import get
from app.workers.celery_app import celery_app

router = APIRouter(tags=["exports"])


@router.post("/batches/{batch_id}/export", status_code=202)
def request_export(batch_id: str):
    if not get("batch", batch_id):
        raise HTTPException(404, "Batch not found")
    celery_app.send_task("pdf_ingestion.export_batch", args=[batch_id])
    return {"batch_id": batch_id, "status": "queued"}


@router.post("/domains/{domain_id}/export", status_code=202)
def request_domain_export(domain_id: str):
    try:
        require_supported_domain(domain_id)
    except ValueError as exc:
        raise HTTPException(422, str(exc)) from exc
    celery_app.send_task("pdf_ingestion.export_domain", args=[domain_id])
    return {"domain_id": domain_id, "status": "queued"}


@router.get("/exports/{export_id}")
def get_export(export_id: str):
    export = get("export", export_id)
    if not export:
        raise HTTPException(404, "Export not found")
    return export
