"""Retry utility with exponential backoff and proper error propagation.

Provides a decorator and context manager for retrying operations that may
fail transiently, while preserving the full exception chain.
"""

import logging
import time
from collections.abc import Callable
from functools import wraps
from typing import Any, TypeVar

from pipeline.exceptions import RetryExhaustedError

logger = logging.getLogger(__name__)

F = TypeVar("F", bound=Callable[..., Any])


def retry(
    max_attempts: int = 3,
    delay_seconds: float = 1.0,
    backoff_factor: float = 2.0,
    retryable_exceptions: tuple[type[Exception], ...] = (Exception,),
) -> Callable[[F], F]:
    """Decorator that retries a function on transient failures.

    Args:
        max_attempts: Maximum number of attempts (including the first).
        delay_seconds: Initial delay between retries.
        backoff_factor: Multiplier applied to delay after each retry.
        retryable_exceptions: Tuple of exception types that should trigger a retry.

    Raises:
        RetryExhaustedError: When all attempts have been exhausted.
            The original exception is chained via __cause__.
    """

    def decorator(func: F) -> F:
        @wraps(func)
        def wrapper(*args: Any, **kwargs: Any) -> Any:
            last_exception: Exception | None = None
            current_delay = delay_seconds

            for attempt in range(1, max_attempts + 1):
                try:
                    return func(*args, **kwargs)
                except retryable_exceptions as exc:
                    last_exception = exc
                    if attempt == max_attempts:
                        break
                    logger.warning(
                        "Attempt %d/%d for %s failed: %s. Retrying in %.1fs...",
                        attempt,
                        max_attempts,
                        func.__name__,
                        exc,
                        current_delay,
                    )
                    time.sleep(current_delay)
                    current_delay *= backoff_factor

            msg = (
                f"{func.__name__} failed after"
                f" {max_attempts} attempts: {last_exception}"
            )
            raise RetryExhaustedError(
                msg,
                attempts=max_attempts,
                cause=last_exception,
            ) from last_exception

        return wrapper  # type: ignore[return-value]

    return decorator
