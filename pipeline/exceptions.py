"""Custom exception hierarchy for the data pipeline.

Provides a structured exception hierarchy so callers can handle errors
at the appropriate granularity without relying on bare Exception catches.
"""


class PipelineError(Exception):
    """Base exception for all pipeline errors."""

    def __init__(self, message: str, *, cause: Exception | None = None) -> None:
        super().__init__(message)
        self.cause = cause


class ConfigurationError(PipelineError):
    """Raised when configuration is missing or invalid."""


class DatabaseConnectionError(PipelineError):
    """Raised when a database connection cannot be established."""


class DatabaseQueryError(PipelineError):
    """Raised when a database query fails."""


class DataIngestionError(PipelineError):
    """Raised when data ingestion fails."""


class DataValidationError(PipelineError):
    """Raised when ingested data fails validation checks."""


class RetryExhaustedError(PipelineError):
    """Raised when all retry attempts have been exhausted."""

    def __init__(
        self, message: str, *, attempts: int, cause: Exception | None = None
    ) -> None:
        super().__init__(message, cause=cause)
        self.attempts = attempts
