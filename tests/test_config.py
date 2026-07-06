"""Tests for configuration loading and validation."""

import os
from unittest.mock import patch

import pytest

from pipeline.config import load_config
from pipeline.exceptions import ConfigurationError


@pytest.fixture
def valid_env():
    """Provide a complete set of valid environment variables."""
    return {
        "PIPELINE_DB_HOST": "localhost",
        "PIPELINE_DB_PORT": "5432",
        "PIPELINE_DB_NAME": "testdb",
        "PIPELINE_DB_USER": "testuser",
        "PIPELINE_DB_PASSWORD": "testpass",
        "PIPELINE_DATA_URL": "https://example.com/data.csv",
        "PIPELINE_BATCH_SIZE": "500",
        "PIPELINE_MAX_RETRIES": "3",
        "PIPELINE_RETRY_DELAY_SECONDS": "1.0",
    }


class TestLoadConfig:
    def test_loads_valid_config(self, valid_env):
        with patch.dict(os.environ, valid_env, clear=False):
            config = load_config()

        assert config.database.host == "localhost"
        assert config.database.port == 5432
        assert config.database.name == "testdb"
        assert config.batch_size == 500
        assert config.max_retries == 3

    def test_raises_on_missing_required_vars(self):
        with (
            patch.dict(os.environ, {}, clear=True),
            pytest.raises(ConfigurationError, match="Missing required"),
        ):
            load_config()

    def test_raises_on_invalid_port(self, valid_env):
        valid_env["PIPELINE_DB_PORT"] = "not_a_number"
        with (
            patch.dict(os.environ, valid_env, clear=False),
            pytest.raises(ConfigurationError, match="must be an integer"),
        ):
            load_config()

    def test_raises_on_port_out_of_range(self, valid_env):
        valid_env["PIPELINE_DB_PORT"] = "99999"
        with (
            patch.dict(os.environ, valid_env, clear=False),
            pytest.raises(ConfigurationError, match="between 1 and 65535"),
        ):
            load_config()

    def test_raises_on_negative_batch_size(self, valid_env):
        valid_env["PIPELINE_BATCH_SIZE"] = "-1"
        with (
            patch.dict(os.environ, valid_env, clear=False),
            pytest.raises(ConfigurationError, match="must be positive"),
        ):
            load_config()

    def test_raises_on_invalid_retry_delay(self, valid_env):
        valid_env["PIPELINE_RETRY_DELAY_SECONDS"] = "abc"
        with (
            patch.dict(os.environ, valid_env, clear=False),
            pytest.raises(ConfigurationError, match="must be a number"),
        ):
            load_config()

    def test_uses_defaults_for_optional_values(self, valid_env):
        # Remove optional vars
        del valid_env["PIPELINE_BATCH_SIZE"]
        del valid_env["PIPELINE_MAX_RETRIES"]
        del valid_env["PIPELINE_RETRY_DELAY_SECONDS"]
        with patch.dict(os.environ, valid_env, clear=False):
            config = load_config()

        assert config.batch_size == 1000
        assert config.max_retries == 3
        assert config.retry_delay_seconds == 2.0

    def test_reports_all_missing_vars_at_once(self):
        """Ensure all missing vars are reported in one error, not one at a time."""
        with (
            patch.dict(os.environ, {}, clear=True),
            pytest.raises(ConfigurationError) as exc_info,
        ):
            load_config()

        error_message = str(exc_info.value)
        assert "PIPELINE_DB_HOST" in error_message
        assert "PIPELINE_DB_PORT" in error_message
        assert "PIPELINE_DB_NAME" in error_message
