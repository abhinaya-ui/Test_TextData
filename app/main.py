import logging
from contextlib import asynccontextmanager
from fastapi import FastAPI, HTTPException, Request
from fastapi.exceptions import RequestValidationError
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from fastapi.staticfiles import StaticFiles
from app.core.config import get_settings
from app.core.database import initialize_database
from app.core.logging import configure_logging
from app.api.router import api_router
from app.core.security import authenticate, client_key, rate_limiter, request_id
from app.workers.errors import safe_error_message

logger = logging.getLogger(__name__)


@asynccontextmanager
async def lifespan(_: FastAPI):
    configure_logging()
    settings = get_settings()
    settings.data_dir.mkdir(parents=True, exist_ok=True)
    settings.upload_dir.mkdir(parents=True, exist_ok=True)
    settings.artifact_dir.mkdir(parents=True, exist_ok=True)
    settings.parquet_dir.mkdir(parents=True, exist_ok=True)
    initialize_database()
    try:
        yield
    finally:
        pass


app = FastAPI(
    title=get_settings().app_name,
    version="1.0.0",
    lifespan=lifespan,
    docs_url="/docs",
    redoc_url="/redoc",
    openapi_url="/openapi.json",
)
settings = get_settings()


def _is_ingestion_write(request: Request) -> bool:
    """Rate-limit ingestion submissions, never browser polling reads.

    Status/content endpoints are polled frequently while OCR runs. Applying
    the upload limiter to those GET requests made healthy jobs appear broken
    with 429 responses.
    """
    if request.method not in {"POST", "PUT", "PATCH"}:
        return False
    path = request.url.path.rstrip("/")
    ingestion_paths = {
        f"{settings.api_prefix}/documents/upload",
        f"{settings.api_prefix}/documents/upload-batch",
        f"{settings.api_prefix}/ingestion/batches",
        f"{settings.api_prefix}/batches/upload",
        f"{settings.api_prefix}/sources/url",
        f"{settings.api_prefix}/sources/wikipedia",
    }
    return path in ingestion_paths

@app.exception_handler(RequestValidationError)
async def validation_error_handler(request: Request, exc: RequestValidationError):
    correlation_id = request_id(request)
    errors = exc.errors()

    logger.warning(
        "Request validation failed: %s",
        errors,
        extra={"request_id": correlation_id, "error_code": "request_validation_error"},
    )

    return JSONResponse(
        status_code=422,
        content={
            "code": "request_validation_error",
            "message": "Request validation failed",
            "details": errors,
        },
        headers={"X-Request-ID": correlation_id},
    )

@app.middleware("http")
async def security_middleware(request: Request, call_next):
    correlation_id = request_id(request)
    try:
        if request.url.path.startswith(settings.api_prefix):
            public_path = request.url.path.rstrip("/") in {
                f"{settings.api_prefix}/health", f"{settings.api_prefix}/health/ready",
            }
            if settings.api_auth_required and not public_path:
                authenticate(request, settings.api_key_values)
            if settings.rate_limit_enabled and _is_ingestion_write(request) and not rate_limiter.allow(
                client_key(request), settings.rate_limit_requests, settings.rate_limit_window_seconds,
            ):
                return JSONResponse(status_code=429, content={"code": "rate_limited", "message": "Too many requests"}, headers={"Retry-After": str(settings.rate_limit_window_seconds), "X-Request-ID": correlation_id})
        response = await call_next(request)
        response.headers["X-Request-ID"] = correlation_id
        return response
    except HTTPException as exc:
        return JSONResponse(status_code=exc.status_code, content=exc.detail if isinstance(exc.detail, dict) else {"code": "request_error", "message": str(exc.detail)}, headers={"X-Request-ID": correlation_id})
    except Exception as exc:
        logger.error("Unhandled API error: %s", safe_error_message(exc), extra={"request_id": correlation_id, "error_code": "internal_server_error"})
        return JSONResponse(status_code=500, content={"code": "internal_server_error", "message": "Internal server error"}, headers={"X-Request-ID": correlation_id})

if settings.cors_origin_values:
    app.add_middleware(CORSMiddleware, allow_origins=settings.cors_origin_values,
                       allow_credentials=False, allow_methods=["GET", "POST", "PUT", "DELETE"],
                       allow_headers=["Authorization", "Content-Type", "X-API-Key", "X-Request-ID"])
app.include_router(api_router, prefix=get_settings().api_prefix)
app.mount("/", StaticFiles(directory="web", html=True), name="web")
