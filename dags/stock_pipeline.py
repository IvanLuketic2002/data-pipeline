from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from datetime import datetime, timedelta
import sys
sys.path.insert(0, '/opt/airflow/scripts')

default_args = {
    'owner': 'airflow',
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

def fetch_stock_data():
    import fetch_data
    symbols = ["AAPL", "GOOGL", "MSFT", "AMZN"]
    for symbol in symbols:
        print(f"Fetching {symbol}...")
        records = fetch_data.get_stock_data(symbol)
        fetch_data.save_to_db(records)
        print(f"Saved {len(records)} records for {symbol}")

def check_data():
    import psycopg2
    conn = psycopg2.connect(
        host="postgres",
        database="airflow",
        user="airflow",
        password="airflow"
    )
    cur = conn.cursor()
    cur.execute("SELECT symbol, COUNT(*), MAX(timestamp) FROM stock_prices GROUP BY symbol")
    rows = cur.fetchall()
    for row in rows:
        print(f"Symbol: {row[0]}, Records: {row[1]}, Latest: {row[2]}")
    cur.close()
    conn.close()

with DAG(
    'stock_data_pipeline',
    default_args=default_args,
    description='Fetch stock prices and store in PostgreSQL',
    schedule_interval='@daily',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['stocks', 'finance'],
) as dag:

    fetch_task = PythonOperator(
        task_id='fetch_stock_data',
        python_callable=fetch_stock_data,
    )

    check_task = PythonOperator(
        task_id='check_data',
        python_callable=check_data,
    )

    fetch_task >> check_task
