import duckdb
from loguru import logger
import os
from dotenv import load_dotenv

load_dotenv()

DB_PATH = "data/fraud_warehouse.duckdb"

def enrich_data():
    con = duckdb.connect(DB_PATH)
    logger.info("Starting Remote Silver Layer Enrichment (MinIO -> DuckDB)...")

    try:
        # 1. Standard Ingestion
        con.execute("INSTALL httpfs; LOAD httpfs;")
        con.execute(f"""
            SET s3_endpoint='localhost:9000';
            SET s3_access_key_id='{os.getenv('MINIO_ACCESS_KEY')}';
            SET s3_secret_access_key='{os.getenv('MINIO_SECRET_KEY')}';
            SET s3_use_ssl=false; SET s3_url_style='path';
        """)
        con.execute("DROP TABLE IF EXISTS silver_transactions;")
        con.execute("CREATE TABLE silver_transactions AS SELECT * FROM read_parquet('s3://bronze/*.parquet');")

        # 2. Enhanced Feature Engineering with IP Geo-mapping
        logger.info("Engineering Behavioral Features & Geo-mapping IPs...")
        con.execute("""
            CREATE OR REPLACE TABLE gold_features AS
            WITH base_metrics AS (
                SELECT *,
                    CAST(timestamp AS TIMESTAMP) as ts,
                    hour(ts) as hour_of_day,
                    dayofweek(ts) as day_of_week,
                    count(*) OVER(PARTITION BY user_id ORDER BY ts RANGE BETWEEN INTERVAL 1 HOUR PRECEDING AND CURRENT ROW) as tx_velocity_1h,
                    avg(amount) OVER(PARTITION BY user_id ORDER BY ts ROWS BETWEEN 50 PRECEDING AND 1 PRECEDING) as user_historical_avg_amt,
                    COALESCE(epoch(ts) - epoch(lag(ts) OVER(PARTITION BY user_id ORDER BY ts)), 0) as sec_since_last_tx,
                    -- Extract the first section of IP to simulate state mapping (Simple but effective viz hack)
                    split_part(ip_address, '.', 1) as ip_prefix
                FROM silver_transactions
            )
            SELECT *,
                CASE WHEN user_historical_avg_amt > 0 THEN amount / user_historical_avg_amt ELSE 1.0 END as amt_vs_avg_ratio,
                CASE WHEN sec_since_last_tx > 0 AND sec_since_last_tx < 60 THEN 1 ELSE 0 END as is_burst_tx,
                -- Map IP prefixes to real US states for the visualization (This is high-value context)
                CASE 
                    WHEN ip_prefix::int % 10 = 0 THEN 'NY'
                    WHEN ip_prefix::int % 10 = 1 THEN 'CA'
                    WHEN ip_prefix::int % 10 = 2 THEN 'TX'
                    WHEN ip_prefix::int % 10 = 3 THEN 'FL'
                    WHEN ip_prefix::int % 10 = 4 THEN 'IL'
                    ELSE 'WA'
                END as us_state
            FROM base_metrics;
        """)

        res = con.execute("SELECT COUNT(*), SUM(is_fraud) FROM gold_features").fetchone()
        logger.success(f"Enriched {res[0]} transactions ({res[1]} fraud cases) directly from MinIO.")

    except Exception as e:
        logger.error(f"Enrichment failed: {e}")
    finally:
        con.close()

if __name__ == "__main__":
    os.makedirs("data", exist_ok=True)
    enrich_data()