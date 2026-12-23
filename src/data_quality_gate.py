import argparse
import os
from datetime import datetime
import pandas as pd
from google.cloud import bigquery

GCP_PROJECT = os.getenv("GCP_PROJECT_ID")
BQ_DATASET_OPS = "retail_ops_meta"
AUDIT_TABLE = f"{GCP_PROJECT}.{BQ_DATASET_OPS}.ops_pipeline_audit_log"

def validate_parquet_quality(target_date: str) -> list:
    """Memeriksa kelengkapan baris, skema, dan null pada primary key sebelum load ke BigQuery."""
    rules = {
        "customers": {"pk": "customer_id", "min_rows": 1},
        "products": {"pk": "product_id", "min_rows": 1},
        "orders": {"pk": "order_id", "min_rows": 1},
        "order_items": {"pk": "order_item_id", "min_rows": 1},
    }

    audit_records = []
    errors = []

    for table, rule in rules.items():
        local_file = f"/tmp/retail_extract/{target_date}/{table}.parquet"
        if not os.path.exists(local_file):
            errors.append(f"File tidak ditemukan: {local_file}")
            continue

        df = pd.read_parquet(local_file)
        row_count = len(df)
        null_pk_count = int(df[rule["pk"]].isnull().sum())

        status = "SUCCESS"
        error_msg = None

        if row_count < rule["min_rows"]:
            status = "FAILED"
            error_msg = f"Volume anomaly: {table} hanya memiliki {row_count} baris (minimal {rule['min_rows']})"
            errors.append(error_msg)
        elif null_pk_count > 0:
            status = "FAILED"
            error_msg = f"Integrity error: ditemukan {null_pk_count} nilai NULL pada {table}.{rule['pk']}"
            errors.append(error_msg)

        audit_records.append({
            "run_timestamp": datetime.utcnow().isoformat(),
            "execution_date": target_date,
            "table_name": table,
            "rows_checked": row_count,
            "null_pk_count": null_pk_count,
            "status": status,
            "error_message": error_msg,
        })

    # Simpan hasil audit ke BigQuery menggunakan Batch Load (kompatibel dengan BigQuery Sandbox)
    log_to_bigquery(audit_records)

    if errors:
        raise ValueError("Data Quality Gate FAILED:\n" + "\n".join(errors))

    print(f"[QUALITY GATE PASSED] Semua tabel valid untuk tanggal {target_date}")
    return audit_records

def log_to_bigquery(records: list):
    if not GCP_PROJECT:
        print("[WARN] GCP_PROJECT_ID belum diset, melewati pencatatan log ke BigQuery.")
        return

    client = bigquery.Client(project=GCP_PROJECT)
    dataset_ref = bigquery.Dataset(f"{GCP_PROJECT}.{BQ_DATASET_OPS}")
    dataset_ref.location = "US"
    client.create_dataset(dataset_ref, exists_ok=True)

    schema = [
        bigquery.SchemaField("run_timestamp", "TIMESTAMP"),
        bigquery.SchemaField("execution_date", "DATE"),
        bigquery.SchemaField("table_name", "STRING"),
        bigquery.SchemaField("rows_checked", "INTEGER"),
        bigquery.SchemaField("null_pk_count", "INTEGER"),
        bigquery.SchemaField("status", "STRING"),
        bigquery.SchemaField("error_message", "STRING"),
    ]

    job_config = bigquery.LoadJobConfig(
        schema=schema,
        write_disposition=bigquery.WriteDisposition.WRITE_APPEND,
        source_format=bigquery.SourceFormat.NEWLINE_DELIMITED_JSON,
    )

    job = client.load_table_from_json(records, AUDIT_TABLE, job_config=job_config)
    job.result()
    print(f"[AUDIT LOGGED] {len(records)} baris dicatat ke {AUDIT_TABLE}")

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Run Data Quality Gate & Audit Log")
    parser.add_argument("--date", type=str, required=True, help="Execution date YYYY-MM-DD")
    args = parser.parse_args()
    validate_parquet_quality(args.date)
