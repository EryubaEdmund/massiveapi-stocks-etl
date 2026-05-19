"""
Massive API Stocks ETL
---------------------
Fetches daily OHLCV stock data for a set of tickers via the Massive REST
client, transforms it, and loads it into a PostgreSQL table.

Schedule : every 60 minutes
Catchup  : disabled
"""

from datetime import datetime, timedelta

import pandas as pd
from io import StringIO
from sqlalchemy import create_engine

from airflow.sdk import dag, task
from massive import RESTClient
from dotenv import load_dotenv
import os

load_dotenv("cfg.env")

TICKERS = ["AAPL", "GOOGL", "AMZN", "TSLA", "NFLX"]

FROM_DATE = "2026-04-22"
TO_DATE = "2026-04-24"


@dag(
    dag_id="massive_stocks_etl",
    start_date=datetime(2026, 4, 22),
    schedule=timedelta(minutes=60),
    catchup=False,
    tags=["stocks", "marketflow"],
)
def stock_pipeline():
    @task
    def fetch_stock() -> str:
        """Pull daily aggregate bars from Massive for each ticker."""
        api_key = os.getenv("MASSIVE_API_KEY")
        if not api_key:
            raise EnvironmentError("MASSIVE_API_KEY is not set.")

        client = RESTClient(api_key)
        clean_data = []

        for ticker in TICKERS:
            aggs = list(
                client.list_aggs(
                    ticker=ticker,
                    multiplier=1,
                    timespan="day",
                    from_=FROM_DATE,
                    to=TO_DATE,
                    limit=100,
                )
            )
            for row in aggs:
                clean_data.append(
                    {
                        "ticker": ticker,
                        "open": getattr(row, "open", None),
                        "high": getattr(row, "high", None),
                        "low": getattr(row, "low", None),
                        "close": getattr(row, "close", None),
                        "volume": getattr(row, "volume", None),
                        "vwap": getattr(row, "vwap", None),
                        "timestamp": getattr(row, "timestamp", None),
                        "transactions": getattr(row, "transactions", None),
                    }
                )

        df = pd.DataFrame(clean_data)
        return df.to_json(orient="records")

    @task
    def transform_stock(raw_data: str) -> str:
        """Parse JSON, convert timestamp, add fetch_date column."""
        df = pd.read_json(StringIO(raw_data), orient="records")
        df["timestamp"] = pd.to_datetime(df["timestamp"], unit="ms", errors="coerce")
        df["fetch_date"] = datetime.now().date()
        df = df.rename(columns={"timestamp": "date"})
        df.columns = df.columns.str.strip().str.lower()
        return df.to_json(orient="records")

    @task
    def load_stock(transformed_data: str) -> None:
        """Append transformed rows to the stock_prices PostgreSQL table."""
        db_url = os.getenv(STOCKS_DB_URL)

        df = pd.read_json(StringIO(transformed_data), orient="records")
        engine = create_engine(db_url)
        with engine.begin() as conn:
            df.to_sql("stock_prices", con=conn, if_exists="append", index=False)
        print(f"Loaded {len(df)} rows into stock_prices.")

    raw_data = fetch_stock()
    transformed_data = transform_stock(raw_data)
    load_stock(transformed_data)


stock_pipeline()
