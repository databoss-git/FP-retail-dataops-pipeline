import argparse
import os
import time
from datetime import datetime, timedelta
import pandas as pd
import psycopg2
from google.cloud import storage

DB_CONFIG = {
    "host": os.getenv("OLTP_DB_HOST", "localhost"),
    "port": os.getenv("OLTP_DB_PORT", "5433"),
    "dbname": os.getenv("OLTP_DB_NAME", "retail_oltp"),
    "user": os.getenv("OLTP_DB_USER", "retail_user"),
    "password": os.getenv("OLTP_DB_PASSWORD", "retail_pass"),
}

GCS_BUCKET = os.getenv("GCS_BUCKET_NAME", "retail-dataops-lake")


def extract_table_to_parquet(conn, table_name: str, query: str, target_date: str) -> dict:
    start_time = time.time()
    df = pd.read_sql_query(query, conn)

    # Tambahkan metadata waktu ekstraksi untuk keperluan audit & debugging
    df["_extracted_at"] = datetime.utcnow().isoformat()
    df["_partition_date"] = target_date

    local_dir = f"/tmp/retail_extract/{target_date}"
    os.makedirs(local_dir, exist_ok=True)
    local_file = f"{local_dir}/{table_name}.parquet"

    df.to_parquet(local_file, index=False, engine="pyarrow")

    # Upload ke GCS dengan path terpartisi (Idempotent: menimpa file tanggal yang sama)
    gcs_path = f"raw/{table_name}/dt={target_date}/{table_name}.parquet"
    client = storage.Client()
    bucket = client.bucket(GCS_BUCKET)
    blob = bucket.blob(gcs_path)
    blob.upload_from_filename(local_file)

    duration = round(time.time() - start_time, 2)
    print(f"[EXTRACT SUCCESS] {table_name} | Date: {target_date} | Rows: {len(df)} | GCS: gs://{GCS_BUCKET}/{gcs_path} ({duration}s)")

    return {
        "table_name": table_name,
        "execution_date": target_date,
        "rows_extracted": len(df),
        "gcs_uri": f"gs://{GCS_BUCKET}/{gcs_path}",
        "duration_seconds": duration,
    }


def run_extraction(target_date: str):
    prev_date = (datetime.strptime(target_date, "%Y-%m-%d") - timedelta(days=1)).strftime("%Y-%m-%d")

    queries = {
        "customers": "SELECT * FROM customers;",
        "products": "SELECT * FROM products;",
        # Menarik transaksi target_date dan H-1 yang mengalami update status
        "orders": f"""
            SELECT * FROM orders
            WHERE DATE(created_at) = '{target_date}'
               OR DATE(updated_at) = '{target_date}'
               OR DATE(created_at) = '{prev_date}';
        """,
        "order_items": f"""
            SELECT oi.*
            FROM order_items oi
            JOIN orders o ON oi.order_id = o.order_id
            WHERE DATE(o.created_at) = '{target_date}'
               OR DATE(o.updated_at) = '{target_date}'
               OR DATE(o.created_at) = '{prev_date}';
        """,
    }

    conn = psycopg2.connect(**DB_CONFIG)
    results = []
    try:
        for table_name, sql in queries.items():
            meta = extract_table_to_parquet(conn, table_name, sql, target_date)
            results.append(meta)
    finally:
        conn.close()

    return results


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Extract PostgreSQL tables to GCS Parquet")
    parser.add_argument("--date", type=str, required=True, help="Execution date YYYY-MM-DD")
    args = parser.parse_args()
    run_extraction(args.date)
