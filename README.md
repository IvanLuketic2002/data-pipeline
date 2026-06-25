# Automated Data Pipeline for Quants

Batch data pipeline simulating real financial data ingestion workflow. Automatically fetches stock prices daily, processes them, and stores in PostgreSQL — similar to pricing feeds used in trading firms.

## Architecture

```
Yahoo Finance API
        │
        ▼
Airflow DAG (scheduled @daily)
        │
        ├── fetch_stock_data task
        │       └── Fetch AAPL, GOOGL, MSFT, AMZN prices
        │
        └── check_data task
                └── Validate records in PostgreSQL
```

## Pipeline Flow

1. Airflow scheduler triggers DAG every day at midnight
2. `fetch_stock_data` task pulls last 7 days of stock prices from Yahoo Finance API
3. Data is cleaned and stored in PostgreSQL `stock_prices` table
4. `check_data` task validates record counts per symbol
5. Airflow UI shows run history, logs, and task status

## Tech Stack
- **Apache Airflow** - Pipeline orchestration and scheduling
- **Python** - Data processing scripts
- **PostgreSQL** - Data storage
- **Docker Compose** - Container orchestration
- **Yahoo Finance API** - Free financial data source

## Database Schema

```sql
CREATE TABLE stock_prices (
    id SERIAL PRIMARY KEY,
    symbol VARCHAR(10),
    price FLOAT,
    timestamp DATE,
    created_at TIMESTAMP DEFAULT NOW()
);
```

## Tracked Symbols
- AAPL (Apple)
- GOOGL (Google)
- MSFT (Microsoft)
- AMZN (Amazon)

## Quick Start

```bash
git clone https://github.com/IvanLuketic2002/data-pipeline.git
cd data-pipeline
docker compose up -d
```

Airflow UI will be available at http://localhost:8080 (admin/admin)

1. Open DAGs tab
2. Enable `stock_data_pipeline`
3. Click the play button to trigger manually

## Cost
$0 - Runs entirely on local Docker Compose
