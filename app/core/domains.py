"""Typed, extensible registry for ingestion-domain profiles."""

from __future__ import annotations

from dataclasses import asdict, dataclass


@dataclass(frozen=True)
class DomainConfig:
    domain_id: str
    name: str
    description: str
    default_language: str = "en"
    allowed_languages: tuple[str, ...] = ("en", "hi", "te", "ta", "bn", "mr")
    extraction_profile: str = "standard"
    quality_profile: str = "standard"
    version: str = "1"
    is_active: bool = True

    def as_dict(self) -> dict:
        return asdict(self)

    def metadata(self) -> dict:
        return {
            "domain_id": self.domain_id,
            "name": self.name,
            "description": self.description,
            "default_language": self.default_language,
            "allowed_languages": list(self.allowed_languages),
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


def create_domain(domain_id: str, name: str | None = None, description: str | None = None) -> DomainConfig:
    """Register a custom domain for the running service."""
    normalized_id = domain_id.strip().lower().replace(" ", "_")
    if not normalized_id or not all(character.isalnum() or character in "_-" for character in normalized_id):
        raise ValueError("domain_id may contain only letters, numbers, '_' or '-'.")
    if normalized_id in DOMAIN_CONFIGS:
        raise ValueError(f"Domain '{normalized_id}' already exists")
    config = DomainConfig(
        normalized_id, (name or normalized_id).strip(),
        (description or f"Custom {name or normalized_id} content").strip(),
    )
    DOMAIN_CONFIGS[normalized_id] = config
    SUPPORTED_DOMAINS[normalized_id] = config.as_dict()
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
    return get_domain_config(domain_id).domain_id


def domain_metadata(domain_id: str) -> dict:
    return get_domain_config(domain_id).metadata()
