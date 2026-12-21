"""Compatibility entry point for the Parquet-only storage mode."""

from app.core.parquet_store import store


def initialize_database() -> None:
    """Initialize the empty Parquet dataset root.

    The runtime has no SQL engine, SQLite file, ORM metadata, or migrations.
    Mutable workflow state is initialized lazily in Redis.
    """
    store.root.mkdir(parents=True, exist_ok=True)
