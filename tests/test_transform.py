"""
Tests for the transform_stock task logic.

Run with:
    pytest tests/
"""

import json
from io import StringIO
from datetime import datetime

import pandas as pd
import pytest


# ---------------------------------------------------------------------------
# Helpers (mirror the task logic so we can test without Airflow context)
# ---------------------------------------------------------------------------

def transform_stock_fn(raw_data: str) -> str:
    df = pd.read_json(StringIO(raw_data), orient="records")
    df["timestamp"] = pd.to_datetime(df["timestamp"], unit="ms", errors="coerce")
    df["fetch_date"] = datetime.now().date()
    df = df.rename(columns={"timestamp": "date"})
    df.columns = df.columns.str.strip().str.lower()
    return df.to_json(orient="records")


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------

@pytest.fixture
def sample_raw_json():
    records = [
        {
            "ticker": "AAPL",
            "open": 170.0,
            "high": 175.5,
            "low": 169.0,
            "close": 174.0,
            "volume": 50_000_000,
            "vwap": 172.5,
            "timestamp": 1745280000000,  # milliseconds epoch
            "transactions": 350_000,
        }
    ]
    return json.dumps(records)


# ---------------------------------------------------------------------------
# Tests
# ---------------------------------------------------------------------------

def test_transform_adds_fetch_date(sample_raw_json):
    result = transform_stock_fn(sample_raw_json)
    df = pd.read_json(StringIO(result), orient="records")
    assert "fetch_date" in df.columns


def test_transform_renames_timestamp_to_date(sample_raw_json):
    result = transform_stock_fn(sample_raw_json)
    df = pd.read_json(StringIO(result), orient="records")
    assert "date" in df.columns
    assert "timestamp" not in df.columns


def test_transform_columns_are_lowercase(sample_raw_json):
    result = transform_stock_fn(sample_raw_json)
    df = pd.read_json(StringIO(result), orient="records")
    for col in df.columns:
        assert col == col.lower(), f"Column '{col}' is not lower-case"


def test_transform_preserves_ticker(sample_raw_json):
    result = transform_stock_fn(sample_raw_json)
    df = pd.read_json(StringIO(result), orient="records")
    assert df["ticker"].iloc[0] == "AAPL"


def test_transform_row_count(sample_raw_json):
    result = transform_stock_fn(sample_raw_json)
    df = pd.read_json(StringIO(result), orient="records")
    assert len(df) == 1


def test_transform_handles_bad_timestamp():
    bad_record = json.dumps([{
        "ticker": "TSLA",
        "open": 200.0,
        "high": 210.0,
        "low": 195.0,
        "close": 205.0,
        "volume": 20_000_000,
        "vwap": 202.0,
        "timestamp": None,
        "transactions": 100_000,
    }])
    result = transform_stock_fn(bad_record)
    df = pd.read_json(StringIO(result), orient="records")
    assert pd.isna(df["date"].iloc[0])
