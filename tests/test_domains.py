import pytest

from app.core.domains import DEFAULT_DOMAIN_ID, DOMAIN_CONFIGS, SUPPORTED_DOMAINS, get_domain_config, require_supported_domain
from app.ingestion.text_pipeline import process_text


def test_initial_domain_ids_are_stable_and_complete():
    assert set(SUPPORTED_DOMAINS) == {
        "education", "entertainment", "historical", "news",
        "blogs", "wikipedia", "common_crawl", "reddit",
    }
    assert DEFAULT_DOMAIN_ID in SUPPORTED_DOMAINS
    assert [require_supported_domain(domain_id) for domain_id in SUPPORTED_DOMAINS] == list(SUPPORTED_DOMAINS)


def test_unsupported_domain_is_rejected_with_supported_values():
    with pytest.raises(ValueError, match="Unsupported domain_id") as error:
        require_supported_domain("unknown")
    assert "education" in str(error.value)
    assert "reddit" in str(error.value)


def test_all_domains_have_extensible_profiles_and_shared_processing():
    assert set(DOMAIN_CONFIGS) == set(SUPPORTED_DOMAINS)
    for domain_id in DOMAIN_CONFIGS:
        config = get_domain_config(domain_id)
        assert config.extraction_profile == "standard"
        assert config.quality_profile == "standard"
        rows = process_text(
            "This is shared processing content for the selected domain.",
            "document-1", domain_id=domain_id,
        )
        assert rows and rows[0]["domain_id"] == domain_id


def test_domain_metadata_is_structured_and_stable():
    metadata = get_domain_config("education").metadata()
    assert metadata["domain_id"] == "education"
    assert metadata["default_language"] == "en"
    assert metadata["allowed_languages"]
    assert metadata["version"] == "1"
