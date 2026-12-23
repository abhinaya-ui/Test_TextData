"""Compatibility entry point for unified visual asset extraction."""

from __future__ import annotations

from app.ingestion.visual_assets import extract_visual_assets


def extract_assets(document: dict) -> None:
    extract_visual_assets(document)
