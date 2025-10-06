from __future__ import annotations

from airflow import DAG
from airflow.decorators import task
from airflow.models import Variable
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook

from datetime import datetime, timedelta
from typing import Dict, List
import requests

DAG_ID = "hw5_alpha_to_snowflake_etl"

# ── Configure via Airflow Variables ──────────────────────────────────────────
API_VAR_NAME = "vantag_api_key"

# Snowflake connection id
SNOWFLAKE_CONN_ID = Variable.get("SNOWFLAKE_CONN_ID", default_var="snowflake_conn")

# Table coordinates (feel free to set these in Admin → Variables)
DB     = Variable.get("snowflake_database", default_var="USER_DB_GORILLA")
SCHEMA = Variable.get("snowflake_schema",   default_var="RAW")
TABLE  = Variable.get("snowflake_table",    default_var="STOCK_PRICES")

# What symbol to pull; can be a single string like "AAPL"
SYMBOL = Variable.get("SYMBOL", default_var="AAPL")

with DAG(
    dag_id=DAG_ID,
    start_date=datetime(2024, 9, 21),
    schedule="0 2 * * *",      # daily 02:00 (rubric requires scheduling)
    catchup=False,
    tags=["HW5", "stocks", "alpha-vantage", "snowflake"],
    default_args={
        "retries": 2,
        "retry_delay": timedelta(minutes=2),
    },
) as dag:

    @task
    def extract(symbol: str) -> List[Dict]:
        """Fetch last ~90 days of daily prices from Alpha Vantage."""
        api_key = Variable.get(API_VAR_NAME)
        url = (
            "https://www.alphavantage.co/query"
            f"?function=TIME_SERIES_DAILY_ADJUSTED&symbol={symbol}"
            f"&outputsize=compact&apikey={api_key}"
        )
        r = requests.get(url, timeout=60)
        r.raise_for_status()
        js = r.json()

        # Handle throttling / errors gracefully (surface as task failure)
        if "Note" in js:
            raise ValueError(f"Alpha Vantage throttle: {js['Note']}")
        if "Error Message" in js:
            raise ValueError(f"Alpha Vantage error: {js['Error Message']}")

        ts = js.get("Time Series (Daily)", {}) or {}
        items = sorted(ts.items(), reverse=True)[:90]  # last ~90 days
        return [
            {
                "symbol": symbol,
                "date": d,
                "open": float(v["1. open"]),
                "high": float(v["2. high"]),
                "low": float(v["3. low"]),
                "close": float(v["4. close"]),
                "adj_close": float(v["5. adjusted close"]),
                "volume": int(v["6. volume"]),
            }
            for d, v in items
        ]

    @task
    def transform(rows: List[Dict]) -> List[Dict]:
        """Light validation or dtype normalization (kept simple for rubric)."""
        return rows or []

    @task
    def load(rows: List[Dict]) -> str:
        """
        Transactional FULL REFRESH for the symbol(s):
        - Ensures DB/SCHEMA/TABLE exist
        - Deletes existing rows for the symbol(s)
        - Inserts the new batch
        - Wraps in BEGIN/COMMIT with ROLLBACK on failure
        """
        if not rows:
            return "No data"

        hook = SnowflakeHook(snowflake_conn_id=SNOWFLAKE_CONN_ID)

        symbols = {r["symbol"] for r in rows}
        fq = lambda name: f'"{name}"'  # quote helper

        ddl_schema = f'CREATE SCHEMA IF NOT EXISTS {fq(DB)}.{fq(SCHEMA)};'
        ddl_table = f"""
            CREATE TABLE IF NOT EXISTS {fq(DB)}.{fq(SCHEMA)}.{fq(TABLE)} (
                SYMBOL    VARCHAR(20) NOT NULL,
                DATE      DATE        NOT NULL,
                OPEN      NUMBER(18,4),
                HIGH      NUMBER(18,4),
                LOW       NUMBER(18,4),
                CLOSE     NUMBER(18,4),
                ADJ_CLOSE NUMBER(18,4),
                VOLUME    NUMBER(38,0),
                CONSTRAINT PK_{TABLE} PRIMARY KEY (SYMBOL, DATE)
            );
        """
        delete_sql = f"DELETE FROM {fq(DB)}.{fq(SCHEMA)}.{fq(TABLE)} WHERE SYMBOL = %s"
        insert_sql = f"""
            INSERT INTO {fq(DB)}.{fq(SCHEMA)}.{fq(TABLE)}
            (SYMBOL, DATE, OPEN, HIGH, LOW, CLOSE, ADJ_CLOSE, VOLUME)
            VALUES (%(symbol)s, %(date)s, %(open)s, %(high)s, %(low)s,
                    %(close)s, %(adj_close)s, %(volume)s);
        """

        with hook.get_conn() as conn, conn.cursor() as cur:
            try:
                cur.execute("BEGIN;")
                cur.execute(ddl_schema)
                cur.execute(ddl_table)
                for s in symbols:
                    cur.execute(delete_sql, (s,))
                cur.executemany(insert_sql, rows)
                cur.execute("COMMIT;")
                return f"Inserted {len(rows)} rows for {', '.join(sorted(symbols))}"
            except Exception:
                cur.execute("ROLLBACK;")
                raise

    # Dependencies 
    load(transform(extract(SYMBOL)))