from pathlib import Path
from types import SimpleNamespace
import zipfile

import pytest

from app.api.pagination import decode_cursor, page_response
from app.core.metrics import MetricsRegistry
from app.core.security import authenticate
from app.ingestion.validation import FileValidationError, _validate_zip_container
from app.ingestion.web_sources import SourceFetchError, _validate_url


def test_cursor_response_is_opaque_and_has_more():
    response = page_response([{"record_id": "a"}, {"record_id": "b"}], 1)
    assert response["items"] == [{"record_id": "a"}]
    assert response["has_more"] is True
    assert decode_cursor(response["next_cursor"]) == "a"


def test_invalid_cursor_is_rejected():
    with pytest.raises(Exception):
        decode_cursor("not-a-valid-cursor")


def test_required_auth_rejects_missing_key():
    with pytest.raises(Exception):
        authenticate(SimpleNamespace(headers={}), {"configured-secret"})


def test_metric_registry_drops_high_cardinality_identifiers():
    registry = MetricsRegistry()
    registry.increment("jobs", job_id="job-1", document_id="doc-1", stage="ocr")
    registry.increment("jobs", job_id="job-2", document_id="doc-2", stage="ocr")
    assert list(registry.snapshot()["counters"]) == ["jobs|stage=ocr"]


def test_private_and_metadata_urls_are_rejected():
    with pytest.raises(SourceFetchError):
        _validate_url("http://127.0.0.1/internal")
    with pytest.raises(SourceFetchError):
        _validate_url("http://169.254.169.254/latest/meta-data/")


def test_archive_path_traversal_is_rejected(tmp_path: Path):
    archive = tmp_path / "unsafe.zip"
    with zipfile.ZipFile(archive, "w") as output:
        output.writestr("../escape.txt", "unsafe")
    with pytest.raises(FileValidationError):
        _validate_zip_container(archive, 1024)
