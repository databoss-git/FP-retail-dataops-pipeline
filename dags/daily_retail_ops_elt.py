import os
import subprocess
from datetime import datetime, timedelta
import requests
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.providers.google.cloud.transfers.gcs_to_bigquery import GCSToBigQueryOperator

GCP_PROJECT = os.getenv("GCP_PROJECT_ID", "your-gcp-project-id")
GCS_BUCKET = os.getenv("GCS_BUCKET_NAME", "retail-dataops-lake")
BQ_RAW_DATASET = "retail_raw"
ALERT_WEBHOOK_URL = os.getenv("ALERT_WEBHOOK_URL", "")

def send_failure_alert(context):
    """Callback otomatis saat task gagal atau melewati SLA (Simulasi On-Call Alerting)."""
    dag_id = context.get("dag").dag_id
    task_id = context.get("task_instance").task_id
    exec_date = context.get("ds")
    log_url = context.get("task_instance").log_url
    exception = context.get("exception")

    alert_message = (
        f"🚨 *[DATAOPS ALERT - PIPELINE FAILED]*\n"
        f"• *DAG:* `{dag_id}`\n"
        f"• *Task:* `{task_id}`\n"
        f"• *Execution Date:* `{exec_date}`\n"
        f"• *Error:* `{str(exception)[:200]}`\n"
        f"• *Action:* Cek `docs/RUNBOOK.md` untuk prosedur RCA & rerun.\n"
        f"• *Log:* {log_url}"
    )
    print(alert_message)

    if ALERT_WEBHOOK_URL:
        try:
            requests.post(ALERT_WEBHOOK_URL, json={"text": alert_message}, timeout=10)
        except Exception as err:
            print(f"[WARN] Gagal mengirim webhook alert: {err}")

def run_python_script(script_path: str, ds: str):
    """Menjalankan skrip Python dari folder /opt/airflow/src dengan parameter tanggal."""
    cmd = ["python3", script_path, "--date", ds]
    result = subprocess.run(cmd, capture_output=True, text=True)
    print(result.stdout)
    if result.returncode != 0:
        print(result.stderr)
        raise RuntimeError(f"Script {script_path} failed with exit code {result.returncode}")

default_args = {
    "owner": "data-ops-team",
    "depends_on_past": False,
    "email_on_failure": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=3),
    "on_failure_callback": send_failure_alert,
    "sla": timedelta(minutes=30),
}

with DAG(
    dag_id="daily_retail_ops_elt",
    default_args=default_args,
    description="Daily idempotent ELT pipeline with Data Quality Gate, BigQuery Partition Load, and dbt",
    schedule="0 22 * * *",  # 05:00 WIB (22:00 UTC H-1)
    start_date=datetime(2026, 12, 20),
    catchup=False,
    max_active_runs=1,
    tags=["dataops", "production", "retail", "elt"],
) as dag:

    extract_oltp_task = PythonOperator(
        task_id="extract_postgres_to_gcs",
        python_callable=run_python_script,
        op_kwargs={"script_path": "/opt/airflow/src/extract_postgres.py", "ds": "{{ ds }}"},
    )

    quality_gate_task = PythonOperator(
        task_id="run_data_quality_gate",
        python_callable=run_python_script,
        op_kwargs={"script_path": "/opt/airflow/src/data_quality_gate.py", "ds": "{{ ds }}"},
    )

    tables = ["customers", "products", "orders", "order_items"]
    load_tasks = []

    for table in tables:
        is_partitioned = table in ["orders", "order_items"]
        destination_table = (
            f"{GCP_PROJECT}.{BQ_RAW_DATASET}.{table}${{{{ ds_nodash }}}}"
            if is_partitioned
            else f"{GCP_PROJECT}.{BQ_RAW_DATASET}.{table}"
        )

        load_bq = GCSToBigQueryOperator(
            task_id=f"load_{table}_to_bq_raw",
            bucket=GCS_BUCKET,
            source_objects=[f"raw/{table}/dt={{{{ ds }}}}/{table}.parquet"],
            destination_project_dataset_table=destination_table,
            source_format="PARQUET",
            write_disposition="WRITE_TRUNCATE",
            create_disposition="CREATE_IF_NEEDED",
            time_partitioning={"type": "DAY", "field": "_partition_date"} if is_partitioned else None,
        )
        load_tasks.append(load_bq)

    dbt_run_and_test = BashOperator(
        task_id="dbt_build_and_test",
        bash_command="cd /opt/airflow/dbt_retail_ops && dbt build --profiles-dir . --vars '{\"execution_date\": \"{{ ds }}\"}'",
    )

    extract_oltp_task >> quality_gate_task >> load_tasks >> dbt_run_and_test
