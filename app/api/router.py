from fastapi import APIRouter
from app.api.routes import upload, documents, processing, health, search, domains, batches, exports, metrics, sources, languages

api_router = APIRouter()
api_router.include_router(upload.router)
api_router.include_router(documents.router)
api_router.include_router(processing.router)
api_router.include_router(health.router)
api_router.include_router(search.router)
api_router.include_router(domains.router)
api_router.include_router(batches.router)
api_router.include_router(exports.router)
api_router.include_router(metrics.router)
api_router.include_router(sources.router)
api_router.include_router(languages.router)
