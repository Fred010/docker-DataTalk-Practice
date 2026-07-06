"""Tests for the retry utility."""

import pytest

from pipeline.exceptions import RetryExhaustedError
from pipeline.utils.retry import retry


class TestRetry:
    def test_succeeds_on_first_attempt(self):
        call_count = 0

        @retry(max_attempts=3, delay_seconds=0.01)
        def succeed():
            nonlocal call_count
            call_count += 1
            return "ok"

        result = succeed()
        assert result == "ok"
        assert call_count == 1

    def test_retries_on_failure_then_succeeds(self):
        call_count = 0

        @retry(max_attempts=3, delay_seconds=0.01)
        def flaky():
            nonlocal call_count
            call_count += 1
            if call_count < 3:
                raise ValueError("transient")
            return "recovered"

        result = flaky()
        assert result == "recovered"
        assert call_count == 3

    def test_raises_retry_exhausted_after_max_attempts(self):
        @retry(max_attempts=2, delay_seconds=0.01)
        def always_fail():
            raise RuntimeError("permanent failure")

        with pytest.raises(RetryExhaustedError) as exc_info:
            always_fail()

        assert exc_info.value.attempts == 2
        assert "permanent failure" in str(exc_info.value)
        assert isinstance(exc_info.value.__cause__, RuntimeError)

    def test_only_retries_specified_exceptions(self):
        call_count = 0

        @retry(
            max_attempts=3,
            delay_seconds=0.01,
            retryable_exceptions=(ValueError,),
        )
        def wrong_exception():
            nonlocal call_count
            call_count += 1
            raise TypeError("not retryable")

        with pytest.raises(TypeError):
            wrong_exception()

        assert call_count == 1

    def test_preserves_exception_chain(self):
        original = OSError("disk full")

        @retry(max_attempts=1, delay_seconds=0.01)
        def fail_once():
            raise original

        with pytest.raises(RetryExhaustedError) as exc_info:
            fail_once()

        assert exc_info.value.__cause__ is original
