"""Main entry point for the data ingestion pipeline.

Sets up logging, loads configuration, and runs the pipeline with
top-level error handling that ensures no error is silently swallowed.
"""

import logging
import sys

from pipeline.config import load_config
from pipeline.exceptions import (
    ConfigurationError,
    DatabaseConnectionError,
    DatabaseQueryError,
    DataIngestionError,
    DataValidationError,
    PipelineError,
    RetryExhaustedError,
)
from pipeline.ingest import run_ingestion


def setup_logging() -> None:
    """Configure structured logging for the pipeline."""
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
        handlers=[logging.StreamHandler(sys.stdout)],
    )


def main() -> int:
    """Run the data pipeline with comprehensive error handling.

    Returns:
        Exit code: 0 for success, 1 for handled errors, 2 for unexpected errors.
    """
    setup_logging()
    logger = logging.getLogger(__name__)

    try:
        config = load_config()
    except ConfigurationError as exc:
        logger.error("Configuration error: %s", exc)
        return 1

    try:
        rows = run_ingestion(config)
        logger.info("Pipeline completed successfully: %d rows ingested", rows)
        return 0

    except DataValidationError as exc:
        logger.error("Data validation failed: %s", exc)
        return 1

    except DataIngestionError as exc:
        logger.error("Data ingestion failed: %s", exc)
        if exc.cause:
            logger.error("Caused by: %s", exc.cause)
        return 1

    except DatabaseConnectionError as exc:
        logger.error("Database connection error: %s", exc)
        if exc.cause:
            logger.error("Caused by: %s", exc.cause)
        return 1

    except DatabaseQueryError as exc:
        logger.error("Database query error: %s", exc)
        if exc.cause:
            logger.error("Caused by: %s", exc.cause)
        return 1

    except RetryExhaustedError as exc:
        logger.error(
            "Operation failed after %d attempts: %s", exc.attempts, exc
        )
        if exc.cause:
            logger.error("Last error: %s", exc.cause)
        return 1

    except PipelineError as exc:
        logger.error("Pipeline error: %s", exc)
        return 1

    except KeyboardInterrupt:
        logger.info("Pipeline interrupted by user")
        return 130

    except Exception as exc:
        logger.critical(
            "Unexpected error: %s: %s", type(exc).__name__, exc, exc_info=True
        )
        return 2


if __name__ == "__main__":
    sys.exit(main())
