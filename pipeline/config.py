"""Configuration management with validation and clear error reporting.

Loads configuration from environment variables and validates that all
required values are present and well-formed before the pipeline starts.
"""

import logging
import os
from dataclasses import dataclass

from pipeline.exceptions import ConfigurationError

logger = logging.getLogger(__name__)

_REQUIRED_FIELDS = ("db_host", "db_port", "db_name", "db_user", "db_password")


@dataclass(frozen=True)
class DatabaseConfig:
    """Immutable database configuration."""

    host: str
    port: int
    name: str
    user: str
    password: str

    @property
    def connection_url(self) -> str:
        return (
            f"postgresql://{self.user}:{self.password}"
            f"@{self.host}:{self.port}/{self.name}"
        )


@dataclass(frozen=True)
class PipelineConfig:
    """Top-level pipeline configuration."""

    database: DatabaseConfig
    data_url: str
    batch_size: int
    max_retries: int
    retry_delay_seconds: float


def load_config() -> PipelineConfig:
    """Load and validate pipeline configuration from environment variables.

    Raises:
        ConfigurationError: If any required variable is missing or invalid.
    """
    missing: list[str] = []

    db_host = os.environ.get("PIPELINE_DB_HOST", "")
    db_port_str = os.environ.get("PIPELINE_DB_PORT", "")
    db_name = os.environ.get("PIPELINE_DB_NAME", "")
    db_user = os.environ.get("PIPELINE_DB_USER", "")
    db_password = os.environ.get("PIPELINE_DB_PASSWORD", "")
    data_url = os.environ.get("PIPELINE_DATA_URL", "")
    batch_size_str = os.environ.get("PIPELINE_BATCH_SIZE", "1000")
    max_retries_str = os.environ.get("PIPELINE_MAX_RETRIES", "3")
    retry_delay_str = os.environ.get("PIPELINE_RETRY_DELAY_SECONDS", "2.0")

    if not db_host:
        missing.append("PIPELINE_DB_HOST")
    if not db_port_str:
        missing.append("PIPELINE_DB_PORT")
    if not db_name:
        missing.append("PIPELINE_DB_NAME")
    if not db_user:
        missing.append("PIPELINE_DB_USER")
    if not db_password:
        missing.append("PIPELINE_DB_PASSWORD")
    if not data_url:
        missing.append("PIPELINE_DATA_URL")

    if missing:
        raise ConfigurationError(
            f"Missing required environment variables: {', '.join(missing)}"
        )

    try:
        db_port = int(db_port_str)
    except ValueError as exc:
        raise ConfigurationError(
            f"PIPELINE_DB_PORT must be an integer, got: {db_port_str!r}"
        ) from exc

    if not (1 <= db_port <= 65535):
        raise ConfigurationError(
            f"PIPELINE_DB_PORT must be between 1 and 65535, got: {db_port}"
        )

    try:
        batch_size = int(batch_size_str)
    except ValueError as exc:
        raise ConfigurationError(
            f"PIPELINE_BATCH_SIZE must be an integer, got: {batch_size_str!r}"
        ) from exc

    if batch_size < 1:
        raise ConfigurationError(
            f"PIPELINE_BATCH_SIZE must be positive, got: {batch_size}"
        )

    try:
        max_retries = int(max_retries_str)
    except ValueError as exc:
        raise ConfigurationError(
            f"PIPELINE_MAX_RETRIES must be an integer, got: {max_retries_str!r}"
        ) from exc

    if max_retries < 0:
        raise ConfigurationError(
            f"PIPELINE_MAX_RETRIES must be non-negative, got: {max_retries}"
        )

    try:
        retry_delay = float(retry_delay_str)
    except ValueError as exc:
        raise ConfigurationError(
            f"PIPELINE_RETRY_DELAY_SECONDS must be a number, got: {retry_delay_str!r}"
        ) from exc

    if retry_delay < 0:
        raise ConfigurationError(
            f"PIPELINE_RETRY_DELAY_SECONDS must be non-negative, got: {retry_delay}"
        )

    db_config = DatabaseConfig(
        host=db_host,
        port=db_port,
        name=db_name,
        user=db_user,
        password=db_password,
    )

    config = PipelineConfig(
        database=db_config,
        data_url=data_url,
        batch_size=batch_size,
        max_retries=max_retries,
        retry_delay_seconds=retry_delay,
    )

    logger.info(
        "Configuration loaded: db=%s:%d/%s, batch_size=%d, max_retries=%d",
        db_config.host,
        db_config.port,
        db_config.name,
        config.batch_size,
        config.max_retries,
    )

    return config
