import hashlib
import uuid
from pathlib import Path


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def new_id() -> str:
    """Return a compact, URL-safe identifier for persisted entities."""
    return uuid.uuid4().hex[:12]
