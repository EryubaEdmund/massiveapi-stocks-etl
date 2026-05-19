# Stock Market Data Orchestration Pipeline

A production-oriented data engineering pipeline that fetches daily OHLCV stock data for a curated set of tickers from Massive API, transforms it, and loads it into a PostgreSQL database — running automatically every 60 minutes.

### Pipeline features

- ETL pipeline development
- Workflow orchestration
- Financial data ingestion
- Environment variable configuration
- Database integration
- Data engineering best practices

---

## Overview

```
         fetch_stock  →  transform_stock  →  load_stock
              |                |                 |
              ▼                ▼                 ▼
        [Massive API]   [Pandas processing]  [PostgreSQL DB]
```

---

## Tickers covered

| Ticker | Company  |
| ------ | -------- |
| AAPL   | Apple    |
| GOOGL  | Alphabet |
| AMZN   | Amazon   |
| TSLA   | Tesla    |
| NFLX   | Netflix  |

---

## Project structure

```
massiveapi_stocks_etl/
├── dags/
│   └── massiveapi_stocks_etl_dag.py   # The Airflow DAG
├── tests/
│   └── test_transform.py   # Unit tests (no Airflow required)
├── .github/
│   └── workflows/
│       └── ci.yml          # GitHub Actions: lint + test
├── cfg.env.example         # Environment variable template
├── requirements.txt
└── README.md
```

---

## Quick start

### 1. Clone & configure

```bash
git clone https://github.com/<your-org>/massiveapi_stocks_etl.git
cd massiveapi_stocks_etl

cp cfg.env.example cfg.env
# Edit cfg.env and fill in your MASSIVE_API_KEY and STOCKS_DB_URL
```

### 2. Install dependencies

```bash
pip install -r requirements.txt
```

### 3. Point Airflow at the DAGs folder

```bash
export AIRFLOW_HOME=$(pwd)
export AIRFLOW__CORE__DAGS_FOLDER=$(pwd)/dags

# First-time setup
airflow db migrate
airflow users create \
    --username admin --password admin \
    --firstname Stocks --lastname Data \
    --role Admin --email admin@example.com
```

### 4. Start Airflow

```bash
airflow webserver --port 8080 &
airflow scheduler &
```

Open http://localhost:8080, find **massiveapi_stocks_etl_dag**, and toggle it on.

---

## Environment variables

| Variable          | Required | Description                                                                  |
| ----------------- | -------- | ---------------------------------------------------------------------------- |
| `MASSIVE_API_KEY` | ✅       | API key for the Massive (Polygon-compatible) REST client                     |
| `STOCKS_DB_URL`   | optional | SQLAlchemy connection string — falls back to the hard-coded default if unset |

---

## Database

The DAG appends rows to a `stock_prices` table (created automatically on first run via `if_exists="append"`).

| Column       | Type      | Notes                            |
| ------------ | --------- | -------------------------------- |
| ticker       | text      | e.g. `AAPL`                      |
| open         | float     |                                  |
| high         | float     |                                  |
| low          | float     |                                  |
| close        | float     |                                  |
| volume       | float     |                                  |
| vwap         | float     | Volume-weighted average price    |
| date         | timestamp | Converted from millisecond epoch |
| transactions | int       | Number of trades in the bar      |
| fetch_date   | date      | Date the pipeline ran            |

---

## Running tests

```bash
pytest tests/ -v
```

No Airflow context is required — the tests exercise the transform logic directly.

---

## CI/CD

GitHub Actions runs automatically on every push and pull request:

- **lint** — `ruff check` on `dags/` and `tests/`
- **test** — `pytest` on Python 3.11 and 3.12

See [`.github/workflows/ci.yml`](.github/workflows/ci.yml).

---

## Customising the pipeline

| What                | Where                                                       |
| ------------------- | ----------------------------------------------------------- |
| Change tickers      | `TICKERS` list at the top of `massiveapi_stocks_etl_dag.py` |
| Change date range   | `FROM_DATE` / `TO_DATE` constants                           |
| Change schedule     | `schedule=timedelta(minutes=60)` in `@dag(...)`             |
| Change target table | `df.to_sql("stock_prices", ...)` in `load_stock`            |

---

## License

MIT
