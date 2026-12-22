from fastapi import APIRouter, HTTPException
from pydantic import BaseModel, Field

from app.core.domains import (
    DOMAIN_CONFIGS,
    create_domain,
    get_domain_config,
    refresh_domains,
    require_supported_domain,
)

router = APIRouter(tags=["domains"])


class DomainCreateRequest(BaseModel):
    domain_id: str = Field(..., min_length=1, max_length=64)
    name: str | None = Field(None, max_length=120)
    description: str | None = Field(None, max_length=500)


@router.get("/domains")
def list_domains():
    refresh_domains()
    return [configuration.metadata() | {"name": configuration.name, "is_active": configuration.is_active}
            for configuration in DOMAIN_CONFIGS.values()]


@router.post("/domains", status_code=201)
def create_domain_route(request: DomainCreateRequest):
    try:
        configuration = create_domain(request.domain_id, request.name, request.description)
    except ValueError as exc:
        raise HTTPException(422, str(exc)) from exc
    return configuration.metadata() | {"name": configuration.name, "is_active": configuration.is_active}


@router.get("/domains/{domain_id}")
def get_domain(domain_id: str):
    try:
        require_supported_domain(domain_id)
    except ValueError as exc:
        raise HTTPException(422, str(exc)) from exc
    configuration = get_domain_config(domain_id)
    return configuration.metadata() | {"name": configuration.name, "is_active": configuration.is_active}
