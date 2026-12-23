"""Typed, extensible registry for ingestion-domain profiles."""

from __future__ import annotations

import json
import os
import tempfile
from dataclasses import asdict, dataclass
from pathlib import Path
from threading import RLock

from app.core.config import get_settings


@dataclass(frozen=True)
class DomainConfig:
    domain_id: str
    name: str
    description: str
    default_language: str = "en"
    # Empty means all currently enabled registry languages. A domain may still
    # persist an explicit allow-list, but the ingestion pipeline never embeds
    # a source-code language list.
    allowed_languages: tuple[str, ...] = ()
    extraction_profile: str = "standard"
    quality_profile: str = "standard"
    version: str = "1"
    is_active: bool = True

    def as_dict(self) -> dict:
        return asdict(self)

    def metadata(self) -> dict:
        from app.ingestion.languages import supported_languages
        return {
            "domain_id": self.domain_id,
            "name": self.name,
            "description": self.description,
            "default_language": self.default_language,
            "allowed_languages": list(self.allowed_languages or sorted(supported_languages())),
            "extraction_profile": self.extraction_profile,
            "quality_profile": self.quality_profile,
            "version": self.version,
        }


_DEFAULT_PROFILES = {
    "extraction_profile": "standard",
    "quality_profile": "standard",
    "version": "1",
}


DOMAIN_CONFIGS: dict[str, DomainConfig] = {
    "education": DomainConfig("education", "education", "Educational material", **_DEFAULT_PROFILES),
    "entertainment": DomainConfig("entertainment", "entertainment", "Entertainment content", **_DEFAULT_PROFILES),
    "historical": DomainConfig("historical", "historical", "Historical documents", **_DEFAULT_PROFILES),
    "news": DomainConfig("news", "news", "News content", **_DEFAULT_PROFILES),
    "blogs": DomainConfig("blogs", "blogs", "Blog content", **_DEFAULT_PROFILES),
    "wikipedia": DomainConfig("wikipedia", "wikipedia", "Wikipedia content", **_DEFAULT_PROFILES),
    "common_crawl": DomainConfig("common_crawl", "common_crawl", "Common Crawl content", **_DEFAULT_PROFILES),
    "reddit": DomainConfig("reddit", "reddit", "Reddit content", **_DEFAULT_PROFILES),
}

# Backward-compatible mapping used by existing callers.
SUPPORTED_DOMAINS = {domain_id: config.as_dict() for domain_id, config in DOMAIN_CONFIGS.items()}
DEFAULT_DOMAIN_ID = "common_crawl"

_DEFAULT_DOMAIN_IDS = frozenset(DOMAIN_CONFIGS)
_DOMAIN_REGISTRY_LOCK = RLock()
_DOMAIN_REGISTRY_MTIME_NS: int | None = None


def _domain_registry_path() -> Path:
    return get_settings().data_dir / "domains.json"


def _load_persisted_domains() -> None:
    """Load custom domains written by another API or worker process."""
    global _DOMAIN_REGISTRY_MTIME_NS

    path = _domain_registry_path()
    try:
        mtime_ns = path.stat().st_mtime_ns
    except FileNotFoundError:
        return
    if _DOMAIN_REGISTRY_MTIME_NS == mtime_ns:
        return

    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
        entries = payload.get("domains", []) if isinstance(payload, dict) else payload
        if not isinstance(entries, list):
            return
        with _DOMAIN_REGISTRY_LOCK:
            for entry in entries:
                if not isinstance(entry, dict):
                    continue
                domain_id = entry.get("domain_id")
                if not isinstance(domain_id, str) or domain_id in _DEFAULT_DOMAIN_IDS:
                    continue
                try:
                    config = DomainConfig(
                        domain_id=domain_id,
                        name=str(entry.get("name") or domain_id),
                        description=str(entry.get("description") or f"Custom {domain_id} content"),
                        default_language=str(entry.get("default_language") or "en"),
                        allowed_languages=tuple(entry.get("allowed_languages") or ()),
                        extraction_profile=str(entry.get("extraction_profile") or "standard"),
                        quality_profile=str(entry.get("quality_profile") or "standard"),
                        version=str(entry.get("version") or "1"),
                        is_active=bool(entry.get("is_active", True)),
                    )
                except (TypeError, ValueError):
                    continue
                DOMAIN_CONFIGS[domain_id] = config
                SUPPORTED_DOMAINS[domain_id] = config.as_dict()
            _DOMAIN_REGISTRY_MTIME_NS = mtime_ns
    except (OSError, json.JSONDecodeError):
        # A malformed optional registry must not prevent the service from
        # starting with its built-in domains.
        return


def _persist_custom_domains() -> None:
    path = _domain_registry_path()
    path.parent.mkdir(parents=True, exist_ok=True)
    payload = {
        "domains": [
            DOMAIN_CONFIGS[domain_id].as_dict()
            for domain_id in DOMAIN_CONFIGS
            if domain_id not in _DEFAULT_DOMAIN_IDS
        ]
    }
    fd, temporary_path = tempfile.mkstemp(
        prefix="domains-", suffix=".json", dir=path.parent,
    )
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as stream:
            json.dump(payload, stream, ensure_ascii=False, indent=2)
            stream.write("\n")
        os.replace(temporary_path, path)
    finally:
        Path(temporary_path).unlink(missing_ok=True)


def refresh_domains() -> None:
    """Refresh custom domains from the shared registry file."""
    _load_persisted_domains()


def create_domain(domain_id: str, name: str | None = None, description: str | None = None) -> DomainConfig:
    """Register a custom domain for the running service."""
    _load_persisted_domains()
    normalized_id = domain_id.strip().lower().replace(" ", "_")
    if not normalized_id or not all(character.isalnum() or character in "_-" for character in normalized_id):
        raise ValueError("domain_id may contain only letters, numbers, '_' or '-'.")
    if normalized_id in DOMAIN_CONFIGS:
        raise ValueError(f"Domain '{normalized_id}' already exists")
    config = DomainConfig(
        normalized_id, (name or normalized_id).strip(),
        (description or f"Custom {name or normalized_id} content").strip(),
    )
    with _DOMAIN_REGISTRY_LOCK:
        DOMAIN_CONFIGS[normalized_id] = config
        SUPPORTED_DOMAINS[normalized_id] = config.as_dict()
        _persist_custom_domains()
    return config


def get_domain_config(domain_id: str) -> DomainConfig:
    try:
        config = DOMAIN_CONFIGS[domain_id]
    except KeyError as exc:
        supported = ", ".join(DOMAIN_CONFIGS)
        raise ValueError(f"Unsupported domain_id '{domain_id}'. Supported domains: {supported}") from exc
    if not config.is_active:
        raise ValueError(f"Domain_id '{domain_id}' is inactive")
    return config


def is_supported_domain(domain_id: str) -> bool:
    try:
        get_domain_config(domain_id)
    except ValueError:
        return False
    return True


def require_supported_domain(domain_id: str) -> str:
    # Do not refresh/mutate the public mapping while a caller is iterating it.
    # API startup and explicit registry refresh still load custom domains.
    try:
        config = DOMAIN_CONFIGS[domain_id]
    except KeyError as exc:
        raise ValueError(f"Unsupported domain_id '{domain_id}'. Supported domains: {', '.join(DOMAIN_CONFIGS)}") from exc
    if not config.is_active:
        raise ValueError(f"Domain_id '{domain_id}' is inactive")
    return config.domain_id


def domain_metadata(domain_id: str) -> dict:
    return get_domain_config(domain_id).metadata()
