from app.workers.errors import classify_exception, safe_error_message


def test_invalid_document_errors_are_permanent():
    info = classify_exception(ValueError("malformed document at /tmp/private.pdf"))
    assert info.retryable is False
    assert info.kind == "permanent"


def test_connection_errors_are_retryable():
    info = classify_exception(ConnectionError("redis://user:secret@host/db"))
    assert info.retryable is True
    assert info.kind == "transient"


def test_safe_error_message_redacts_paths_and_dependencies():
    message = safe_error_message(RuntimeError("failed /home/abhi/file.pdf redis://user:secret@host/db"))
    assert "/home/abhi" not in message
    assert "secret@host" not in message
