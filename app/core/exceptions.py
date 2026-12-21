class IngestionError(Exception):
    """Base exception for expected ingestion failures."""


class InvalidPDFError(IngestionError):
    pass


class PasswordProtectedPDFError(InvalidPDFError):
    pass


class ExtractionError(IngestionError):
    pass
