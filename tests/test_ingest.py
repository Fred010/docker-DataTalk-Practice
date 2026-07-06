"""Tests for the data ingestion module."""

import pandas as pd
import pytest

from pipeline.exceptions import DataValidationError
from pipeline.ingest import validate_dataframe


class TestValidateDataframe:
    def _make_valid_df(self) -> pd.DataFrame:
        """Create a minimal valid DataFrame."""
        return pd.DataFrame(
            {
                "vendor_id": [1, 2],
                "pickup_datetime": ["2023-01-01 10:00:00", "2023-01-01 11:00:00"],
                "dropoff_datetime": ["2023-01-01 10:30:00", "2023-01-01 11:30:00"],
                "passenger_count": [1, 2],
                "trip_distance": [1.5, 2.0],
                "pickup_longitude": [-73.9, -73.8],
                "pickup_latitude": [40.7, 40.8],
                "dropoff_longitude": [-73.95, -73.85],
                "dropoff_latitude": [40.75, 40.85],
                "payment_type": [1, 2],
                "fare_amount": [10.0, 15.0],
                "tip_amount": [2.0, 3.0],
                "total_amount": [12.0, 18.0],
            }
        )

    def test_passes_valid_data(self):
        df = self._make_valid_df()
        result = validate_dataframe(df)
        assert len(result) == 2

    def test_raises_on_empty_dataframe(self):
        df = pd.DataFrame()
        with pytest.raises(DataValidationError, match="empty"):
            validate_dataframe(df)

    def test_raises_on_missing_core_columns(self):
        df = pd.DataFrame({"vendor_id": [1], "trip_distance": [1.0]})
        with pytest.raises(DataValidationError, match="missing core columns"):
            validate_dataframe(df)

    def test_handles_alternative_column_names(self):
        """Test that common NYC taxi column aliases are recognized."""
        df = pd.DataFrame(
            {
                "vendorid": [1],
                "tpep_pickup_datetime": ["2023-01-01 10:00:00"],
                "tpep_dropoff_datetime": ["2023-01-01 10:30:00"],
                "passenger_count": [1],
                "trip_distance": [1.5],
                "pickup_longitude": [-73.9],
                "pickup_latitude": [40.7],
                "dropoff_longitude": [-73.95],
                "dropoff_latitude": [40.75],
                "payment_type": [1],
                "fare_amount": [10.0],
                "tip_amount": [2.0],
                "total_amount": [12.0],
            }
        )
        result = validate_dataframe(df)
        assert "vendor_id" in result.columns
        assert "pickup_datetime" in result.columns

    def test_raises_on_invalid_datetime(self):
        df = self._make_valid_df()
        df["pickup_datetime"] = "not-a-date"
        with pytest.raises(DataValidationError, match="invalid datetime"):
            validate_dataframe(df)

    def test_drops_rows_with_null_datetimes(self):
        df = self._make_valid_df()
        # Add a row with both datetimes null
        null_row = pd.DataFrame(
            {
                "vendor_id": [3],
                "pickup_datetime": [None],
                "dropoff_datetime": [None],
                "passenger_count": [1],
                "trip_distance": [0.0],
                "pickup_longitude": [None],
                "pickup_latitude": [None],
                "dropoff_longitude": [None],
                "dropoff_latitude": [None],
                "payment_type": [None],
                "fare_amount": [None],
                "tip_amount": [None],
                "total_amount": [None],
            }
        )
        df = pd.concat([df, null_row], ignore_index=True)
        result = validate_dataframe(df)
        assert len(result) == 2

    def test_raises_when_all_rows_invalid(self):
        df = pd.DataFrame(
            {
                "vendor_id": [1],
                "pickup_datetime": [None],
                "dropoff_datetime": [None],
                "passenger_count": [1],
                "trip_distance": [1.0],
                "pickup_longitude": [None],
                "pickup_latitude": [None],
                "dropoff_longitude": [None],
                "dropoff_latitude": [None],
                "payment_type": [None],
                "fare_amount": [None],
                "tip_amount": [None],
                "total_amount": [None],
            }
        )
        with pytest.raises(DataValidationError, match="All rows were invalid"):
            validate_dataframe(df)

    def test_fills_missing_optional_columns_with_none(self):
        """Optional columns that are missing get filled with None."""
        df = pd.DataFrame(
            {
                "pickup_datetime": ["2023-01-01 10:00:00"],
                "dropoff_datetime": ["2023-01-01 10:30:00"],
            }
        )
        result = validate_dataframe(df)
        assert result["vendor_id"].isna().all()
        assert result["fare_amount"].isna().all()
