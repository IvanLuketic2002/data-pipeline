import requests
import json
import psycopg2
from datetime import datetime

def get_stock_data(symbol):
    url = f"https://query1.finance.yahoo.com/v8/finance/chart/{symbol}?interval=1d&range=7d"
    headers = {"User-Agent": "Mozilla/5.0"}
    response = requests.get(url, headers=headers)
    data = response.json()
    
    timestamps = data["chart"]["result"][0]["timestamp"]
    closes = data["chart"]["result"][0]["indicators"]["quote"][0]["close"]
    
    result = []
    for ts, price in zip(timestamps, closes):
        if price:
            result.append({
                "symbol": symbol,
                "price": round(price, 2),
                "timestamp": datetime.fromtimestamp(ts).strftime("%Y-%m-%d")
            })
    return result

def save_to_db(records):
    conn = psycopg2.connect(
        host="postgres",
        database="airflow",
        user="airflow",
        password="airflow"
    )
    cur = conn.cursor()
    cur.execute("""
        CREATE TABLE IF NOT EXISTS stock_prices (
            id SERIAL PRIMARY KEY,
            symbol VARCHAR(10),
            price FLOAT,
            timestamp DATE,
            created_at TIMESTAMP DEFAULT NOW()
        )
    """)
    for r in records:
        cur.execute(
            "INSERT INTO stock_prices (symbol, price, timestamp) VALUES (%s, %s, %s)",
            (r["symbol"], r["price"], r["timestamp"])
        )
    conn.commit()
    cur.close()
    conn.close()
    print(f"Saved {len(records)} records to database")

if __name__ == "__main__":
    symbols = ["AAPL", "GOOGL", "MSFT", "AMZN"]
    for symbol in symbols:
        print(f"Fetching {symbol}...")
        records = get_stock_data(symbol)
        save_to_db(records)
        print(f"Done {symbol} - {len(records)} records")
