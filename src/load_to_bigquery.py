import argparse
import os
from google.cloud import bigquery

GCP_PROJECT = os.getenv("GCP_PROJECT_ID")
BQ_RAW_DATASET = "retail_raw"

def load_parquet_to_bq(target_date: str):
    if not GCP_PROJECT:
        raise ValueError("GCP_PROJECT_ID belum diatur di environment variables.")

    client = bigquery.Client(project=GCP_PROJECT)
    dataset_ref = bigquery.Dataset(f"{GCP_PROJECT}.{BQ_RAW_DATASET}")
    dataset_ref.location = "US"
    client.create_dataset(dataset_ref, exists_ok=True)

    ds_nodash = target_date.replace("-", "")
    tables = ["customers", "products", "orders", "order_items"]

    for table in tables:
        local_file = f"/tmp/retail_extract/{target_date}/{table}.parquet"
        is_partitioned = table in ["orders", "order_items"]
        table_id = (
            f"{GCP_PROJECT}.{BQ_RAW_DATASET}.{table}${ds_nodash}"
            if is_partitioned
            else f"{GCP_PROJECT}.{BQ_RAW_DATASET}.{table}"
        )

        job_config = bigquery.LoadJobConfig(
            source_format=bigquery.SourceFormat.PARQUET,
            write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
            autodetect=True,
        )
        if is_partitioned:
            job_config.time_partitioning = bigquery.TimePartitioning(
                type_=bigquery.TimePartitioningType.DAY,
                field="_partition_date",
            )

        with open(local_file, "rb") as f:
            job = client.load_table_from_file(f, table_id, job_config=job_config)
        job.result()
        print(f"[BQ LOAD SUCCESS] {local_file} -> {table_id}")

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--date", type=str, required=True)
    args = parser.parse_args()
    load_parquet_to_bq(args.date)
