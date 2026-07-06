"""Database connection management with proper error handling.

Provides a connection manager that handles connection lifecycle, retries
on transient failures, and surfaces clear errors on permanent failures.
"""

import contextlib
import logging
from collections.abc import Generator

import psycopg2
import psycopg2.extras

from pipeline.config import DatabaseConfig
from pipeline.exceptions import DatabaseConnectionError, DatabaseQueryError
from pipeline.utils.retry import retry

logger = logging.getLogger(__name__)


class DatabaseManager:
    """Manages PostgreSQL connections with proper error handling."""

    def __init__(self, config: DatabaseConfig, max_retries: int = 3) -> None:
        self._config = config
        self._max_retries = max_retries
        self._connection: psycopg2.extensions.connection | None = None

    @retry(
        max_attempts=3,
        delay_seconds=2.0,
        retryable_exceptions=(psycopg2.OperationalError,),
    )
    def connect(self) -> None:
        """Establish a database connection with retry logic.

        Raises:
            DatabaseConnectionError: If connection cannot be established
                after all retry attempts.
        """
        try:
            self._connection = psycopg2.connect(
                host=self._config.host,
                port=self._config.port,
                dbname=self._config.name,
                user=self._config.user,
                password=self._config.password,
            )
            self._connection.set_session(autocommit=False)
            logger.info(
                "Connected to database %s at %s:%d",
                self._config.name,
                self._config.host,
                self._config.port,
            )
        except psycopg2.OperationalError as exc:
            logger.error(
                "Failed to connect to database %s at %s:%d: %s",
                self._config.name,
                self._config.host,
                self._config.port,
                exc,
            )
            raise

    def disconnect(self) -> None:
        """Close the database connection safely."""
        if self._connection is not None and not self._connection.closed:
            try:
                self._connection.close()
                logger.info("Database connection closed")
            except psycopg2.Error as exc:
                logger.warning("Error closing database connection: %s", exc)
            finally:
                self._connection = None

    @contextlib.contextmanager
    def transaction(self) -> Generator[psycopg2.extensions.cursor, None, None]:
        """Context manager for database transactions.

        Automatically commits on success, rolls back on failure.
        Surfaces errors as DatabaseQueryError with the original exception chained.

        Yields:
            A database cursor within an active transaction.

        Raises:
            DatabaseConnectionError: If no active connection exists.
            DatabaseQueryError: If the transaction fails.
        """
        if self._connection is None or self._connection.closed:
            raise DatabaseConnectionError(
                "No active database connection. Call connect() first."
            )

        cursor = self._connection.cursor()
        try:
            yield cursor
            self._connection.commit()
        except psycopg2.Error as exc:
            self._connection.rollback()
            raise DatabaseQueryError(
                f"Transaction failed: {exc}", cause=exc
            ) from exc
        finally:
            cursor.close()

    def execute_query(self, query: str, params: tuple | None = None) -> list[tuple]:
        """Execute a SELECT query and return results.

        Args:
            query: SQL query string.
            params: Optional query parameters.

        Returns:
            List of result tuples.

        Raises:
            DatabaseConnectionError: If no active connection exists.
            DatabaseQueryError: If the query fails.
        """
        if self._connection is None or self._connection.closed:
            raise DatabaseConnectionError(
                "No active database connection. Call connect() first."
            )

        try:
            with self._connection.cursor() as cursor:
                cursor.execute(query, params)
                results = cursor.fetchall()
                return results
        except psycopg2.Error as exc:
            raise DatabaseQueryError(
                f"Query execution failed: {exc}", cause=exc
            ) from exc

    def execute_batch(
        self,
        query: str,
        data: list[tuple],
        batch_size: int = 1000,
    ) -> int:
        """Execute a batch insert/update operation.

        Args:
            query: SQL query string with placeholders.
            data: List of parameter tuples.
            batch_size: Number of records per batch.

        Returns:
            Total number of rows affected.

        Raises:
            DatabaseConnectionError: If no active connection exists.
            DatabaseQueryError: If the batch operation fails.
        """
        if self._connection is None or self._connection.closed:
            raise DatabaseConnectionError(
                "No active database connection. Call connect() first."
            )

        if not data:
            logger.info("No data to insert, skipping batch operation")
            return 0

        total_rows = 0
        for i in range(0, len(data), batch_size):
            batch = data[i : i + batch_size]
            try:
                with self._connection.cursor() as cursor:
                    psycopg2.extras.execute_batch(cursor, query, batch)
                    total_rows += cursor.rowcount
                self._connection.commit()
                logger.debug(
                    "Batch %d: inserted %d rows",
                    i // batch_size + 1,
                    len(batch),
                )
            except psycopg2.Error as exc:
                self._connection.rollback()
                raise DatabaseQueryError(
                    f"Batch insert failed at offset {i}: {exc}", cause=exc
                ) from exc

        logger.info("Batch operation complete: %d total rows affected", total_rows)
        return total_rows

    def ensure_table_exists(self, create_table_sql: str) -> None:
        """Create a table if it doesn't exist.

        Args:
            create_table_sql: CREATE TABLE IF NOT EXISTS statement.

        Raises:
            DatabaseConnectionError: If no active connection exists.
            DatabaseQueryError: If table creation fails.
        """
        with self.transaction() as cursor:
            cursor.execute(create_table_sql)
            logger.info("Table creation/verification complete")
