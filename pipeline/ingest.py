"""Data ingestion module with proper error handling.

Downloads data from a URL, validates it, and loads it into PostgreSQL.
Every failure mode is surfaced explicitly rather than being silently swallowed.
"""

import io
import logging
from collections.abc import Iterator

import pandas as pd
import requests

from pipeline.config import PipelineConfig
from pipeline.database import DatabaseManager
from pipeline.exceptions import (
    DataIngestionError,
    DataValidationError,
    RetryExhaustedError,
)
from pipeline.utils.retry import retry

logger = logging.getLogger(__name__)

CREATE_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS trips (
    id SERIAL PRIMARY KEY,
    vendor_id INTEGER,
    pickup_datetime TIMESTAMP,
    dropoff_datetime TIMESTAMP,
    passenger_count INTEGER,
    trip_distance FLOAT,
    pickup_longitude FLOAT,
    pickup_latitude FLOAT,
    dropoff_longitude FLOAT,
    dropoff_latitude FLOAT,
    payment_type INTEGER,
    fare_amount FLOAT,
    tip_amount FLOAT,
    total_amount FLOAT,
    ingested_at TIMESTAMP DEFAULT NOW()
)
"""

INSERT_SQL = """
INSERT INTO trips (
    vendor_id, pickup_datetime, dropoff_datetime, passenger_count,
    trip_distance, pickup_longitude, pickup_latitude,
    dropoff_longitude, dropoff_latitude, payment_type,
    fare_amount, tip_amount, total_amount
) VALUES (
    %(vendor_id)s, %(pickup_datetime)s, %(dropoff_datetime)s,
    %(passenger_count)s, %(trip_distance)s, %(pickup_longitude)s,
    %(pickup_latitude)s, %(dropoff_longitude)s, %(dropoff_latitude)s,
    %(payment_type)s, %(fare_amount)s, %(tip_amount)s, %(total_amount)s
)
"""

EXPECTED_COLUMNS = {
    "vendor_id",
    "pickup_datetime",
    "dropoff_datetime",
    "passenger_count",
    "trip_distance",
    "pickup_longitude",
    "pickup_latitude",
    "dropoff_longitude",
    "dropoff_latitude",
    "payment_type",
    "fare_amount",
    "tip_amount",
    "total_amount",
}


def download_data(url: str, max_retries: int = 3) -> pd.DataFrame:
    """Download CSV data from a URL with retry logic.

    Args:
        url: URL to download data from.
        max_retries: Maximum number of download attempts.

    Returns:
        DataFrame containing the downloaded data.

    Raises:
        DataIngestionError: If download fails after all retries.
    """

    @retry(
        max_attempts=max_retries,
        delay_seconds=2.0,
        retryable_exceptions=(requests.RequestException,),
    )
    def _download() -> pd.DataFrame:
        logger.info("Downloading data from %s", url)
        response = requests.get(url, timeout=30, stream=True)
        response.raise_for_status()

        content_length = response.headers.get("Content-Length")
        if content_length:
            logger.info("Download size: %s bytes", content_length)

        content = response.content
        if not content:
            raise DataIngestionError(f"Empty response from {url}")

        if url.endswith(".csv.gz") or url.endswith(".gz"):
            df = pd.read_csv(io.BytesIO(content), compression="gzip")
        elif url.endswith(".parquet"):
            df = pd.read_parquet(io.BytesIO(content))
        else:
            df = pd.read_csv(io.BytesIO(content))

        logger.info("Downloaded %d rows from %s", len(df), url)
        return df

    try:
        return _download()
    except RetryExhaustedError as exc:
        raise DataIngestionError(
            f"Failed to download data from {url} after retries", cause=exc
        ) from exc


def validate_dataframe(df: pd.DataFrame) -> pd.DataFrame:
    """Validate and clean the downloaded DataFrame.

    Args:
        df: Raw DataFrame to validate.

    Returns:
        Cleaned DataFrame ready for insertion.

    Raises:
        DataValidationError: If data fails validation checks.
    """
    if df.empty:
        raise DataValidationError("Downloaded data is empty")

    # Normalize column names to lowercase with underscores
    df.columns = df.columns.str.lower().str.replace(" ", "_")

    # Check for required columns (allow flexible column naming)
    available_columns = set(df.columns)
    missing_columns = EXPECTED_COLUMNS - available_columns

    if missing_columns:
        # Try common alternative column names
        column_aliases = {
            "vendor_id": ["vendorid", "vendor"],
            "pickup_datetime": ["tpep_pickup_datetime", "lpep_pickup_datetime"],
            "dropoff_datetime": ["tpep_dropoff_datetime", "lpep_dropoff_datetime"],
            "passenger_count": ["passengers"],
            "trip_distance": ["distance"],
            "payment_type": ["payment"],
        }

        for standard_name, aliases in column_aliases.items():
            if standard_name in missing_columns:
                for alias in aliases:
                    if alias in available_columns:
                        df = df.rename(columns={alias: standard_name})
                        missing_columns.discard(standard_name)
                        break

    # Allow partial data — only require core columns
    core_columns = {"pickup_datetime", "dropoff_datetime"}
    missing_core = core_columns - set(df.columns)
    if missing_core:
        raise DataValidationError(
            f"Data is missing core columns: {', '.join(sorted(missing_core))}. "
            f"Available columns: {', '.join(sorted(df.columns))}"
        )

    # Fill missing optional numeric columns with None
    for col in EXPECTED_COLUMNS:
        if col not in df.columns:
            df[col] = None

    # Validate data types for datetime columns
    for dt_col in ["pickup_datetime", "dropoff_datetime"]:
        try:
            df[dt_col] = pd.to_datetime(df[dt_col])
        except (ValueError, TypeError) as exc:
            raise DataValidationError(
                f"Column {dt_col!r} contains invalid datetime values: {exc}"
            ) from exc

    # Filter out rows where both datetimes are null
    null_mask = df["pickup_datetime"].isna() & df["dropoff_datetime"].isna()
    dropped_count = null_mask.sum()
    if dropped_count > 0:
        logger.warning(
            "Dropping %d rows with null pickup and dropoff datetimes", dropped_count
        )
        df = df[~null_mask]

    if df.empty:
        raise DataValidationError(
            "All rows were invalid after validation (null datetimes)"
        )

    logger.info("Validation passed: %d valid rows", len(df))
    return df[list(EXPECTED_COLUMNS)]


def iter_batches(df: pd.DataFrame, batch_size: int) -> Iterator[list[dict]]:
    """Yield batches of records from a DataFrame.

    Args:
        df: DataFrame to batch.
        batch_size: Number of records per batch.

    Yields:
        Lists of record dictionaries.
    """
    for start in range(0, len(df), batch_size):
        batch_df = df.iloc[start : start + batch_size]
        # Convert NaN/NaT to None for database insertion
        records = batch_df.where(batch_df.notna(), None).to_dict("records")
        yield records


def run_ingestion(config: PipelineConfig) -> int:
    """Execute the full data ingestion pipeline.

    Args:
        config: Pipeline configuration.

    Returns:
        Number of rows successfully ingested.

    Raises:
        DataIngestionError: If the ingestion process fails.
        DataValidationError: If downloaded data is invalid.
        DatabaseConnectionError: If database is unreachable.
        DatabaseQueryError: If database operations fail.
    """
    logger.info("Starting data ingestion pipeline")

    # Download data
    df = download_data(config.data_url, max_retries=config.max_retries)

    # Validate data
    df = validate_dataframe(df)

    # Connect to database
    db = DatabaseManager(config.database, max_retries=config.max_retries)
    try:
        db.connect()
    except RetryExhaustedError as exc:
        raise DataIngestionError(
            "Cannot connect to database after retries", cause=exc
        ) from exc

    try:
        # Ensure table exists
        db.ensure_table_exists(CREATE_TABLE_SQL)

        # Insert data in batches
        total_inserted = 0
        for batch_num, batch in enumerate(
            iter_batches(df, config.batch_size), start=1
        ):
            with db.transaction() as cursor:
                for record in batch:
                    cursor.execute(INSERT_SQL, record)
                total_inserted += len(batch)
                logger.info(
                    "Batch %d: inserted %d rows (total: %d)",
                    batch_num,
                    len(batch),
                    total_inserted,
                )

        logger.info("Ingestion complete: %d rows inserted", total_inserted)
        return total_inserted
    finally:
        db.disconnect()
