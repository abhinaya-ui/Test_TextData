"""Runtime language registry API."""
from __future__ import annotations

from typing import Any

from fastapi import APIRouter, HTTPException, Request
from pydantic import BaseModel, Field

from app.core.config import get_settings
from app.core.security import authenticate
from app.ingestion.languages import (
    LanguageProfile, get_language_profile, language_profiles, register_language,
    update_language,
)

router = APIRouter(tags=["languages"])


class LanguageRequest(BaseModel):
    code: str = Field(..., min_length=2, max_length=16)
    name: str
    script: str | None = None
    supported_scripts: list[str] = Field(default_factory=list)
    aliases: list[str] = Field(default_factory=list)
    bcp47_tags: list[str] = Field(default_factory=list)
    ocr_engine_mappings: dict[str, str] = Field(default_factory=dict)
    sentence_segmentation: list[str] = Field(default_factory=lambda: ["punctuation"])
    tokenization: list[str] = Field(default_factory=lambda: ["unicode_words"])
    language_detection: list[str] = Field(default_factory=lambda: ["statistical_optional"])
    nlp_model_capabilities: list[str] = Field(default_factory=list)
    enabled: bool = True
    version: str = "1"
    keywords: list[str] = Field(default_factory=list)
    abbreviations: list[str] = Field(default_factory=list)
    script_ranges: dict[str, list[int]] = Field(default_factory=dict)


def _authorized(request: Request) -> None:
    settings = get_settings()
    if settings.language_registry_api_key:
        authenticate(request, {settings.language_registry_api_key})
    elif settings.app_env.lower() == "production":
        raise HTTPException(503, "Language registry authorization is not configured")


def _response(profile: LanguageProfile) -> dict[str, Any]:
    return profile.as_dict()


@router.get("/languages")
def list_languages():
    return {"registry_version": _registry_version(),
            "languages": [_response(profile) for profile in language_profiles().values()]}


@router.post("/languages", status_code=201)
def create_language(request: Request, payload: LanguageRequest):
    _authorized(request)
    try:
        profile = register_language(LanguageProfile(
            code=payload.code, script=payload.script, name=payload.name,
            supported_scripts=tuple(payload.supported_scripts), aliases=tuple(payload.aliases),
            bcp47_tags=tuple(payload.bcp47_tags), ocr_engine_mappings=payload.ocr_engine_mappings,
            sentence_segmentation=tuple(payload.sentence_segmentation), tokenization=tuple(payload.tokenization),
            language_detection=tuple(payload.language_detection),
            nlp_model_capabilities=tuple(payload.nlp_model_capabilities), enabled=payload.enabled,
            version=payload.version, keywords=frozenset(payload.keywords),
            abbreviations=frozenset(payload.abbreviations),
            script_ranges={key: tuple(value) for key, value in payload.script_ranges.items()},
        ))
        return _response(profile)
    except (TypeError, ValueError) as exc:
        raise HTTPException(422, str(exc)) from exc


@router.patch("/languages/{code}")
def patch_language(code: str, request: Request, changes: dict[str, Any]):
    _authorized(request)
    try:
        profile = update_language(code, changes)
        return _response(profile)
    except (TypeError, ValueError) as exc:
        raise HTTPException(422, str(exc)) from exc


def _registry_version() -> str:
    from app.ingestion.languages import refresh_language_registry
    return refresh_language_registry()
