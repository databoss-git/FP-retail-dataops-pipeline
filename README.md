Retail DataOps Pipeline (FP-retail-dataops-pipeline)

Production-grade idempotent ELT pipeline dengan pengecekan kualitas data otomatis (data quality gates), pemantauan SLA harian, notifikasi kegagalan (failure alerting), pencatatan log audit metadata, serta panduan pemulihan insiden (incident runbook).
Proyek ini dirancang untuk mencerminkan standar operasional harian seorang Data Engineer / Data Operations (DataOps) dalam memastikan ketersediaan dan akurasi data sebelum jam operasional bisnis dimulai.

Arsitektur Sistem

Tampilkan Kode
Download diagram SVG
Catatan Lingkungan Eksekusi: Untuk pengujian gratis tanpa akun penagihan aktif, proyek ini juga mendukung mode BigQuery Sandbox. Lihat detail adaptasi arsitektur, strategi batch load lokal, dan perbandingannya dengan mode produksi di docs/career_docs/README.md.

Tech Stack

• Orchestration & Monitoring: Apache Airflow 2.9 (LocalExecutor, SLA Monitoring, Failure Callbacks)
• Ingestion & Quality Gate: Python 3.11 (Pandas, PyArrow, Psycopg2, Requests)
• Data Lake & Warehouse: Google Cloud Storage (Parquet terpartisi dt=YYYY-MM-DD) & Google BigQuery
• Data Transformation & Testing: dbt Core (dbt-bigquery)
• Infrastructure: Docker & Docker Compose

Fitur Utama Standar Produksi

1. 100% Idempotent Pipeline (Aman saat Rerun & Backfill)
	• Ekstraksi ke GCS menimpa partisi tanggal spesifik (raw/<table>/dt=YYYY-MM-DD/).
	• Pemuatan ke BigQuery menggunakan WRITE_TRUNCATE berbasis partisi (table$YYYYMMDD) dan deduplikasi ROW_NUMBER() di lapisan staging dbt.
2. Automated Data Quality Gate & Audit Logging
	• Sebelum data masuk ke Data Warehouse, src/data_quality_gate.py bertindak sebagai circuit breaker untuk memvalidasi kelengkapan baris dan integritas Primary Key, lalu mencatat hasilnya ke tabel retail_ops_meta.ops_pipeline_audit_log.
	• Pengujian lanjutan dijalankan via dbt build (unique, not_null, accepted_values).
3. Proactive Alerting & Operational Runbook
	• Dilengkapi konfigurasi on_failure_callback dan sla pada Airflow serta SOP pemulihan insiden lengkap di docs/RUNBOOK.md.
4. Cross-Functional SQL Ad-Hoc Tickets
	• Menyediakan studi kasus penyelesaian tiket lintas divisi (Finance, Operasional, Produk) yang teroptimasi di folder sql_adhoc_tickets/.

Struktur Repositori

Tampilkan Kode
Download diagram SVG

Cara Menjalankan Secara Lokal

1. Clone repositori & siapkan environment:bash
git clone https://github.com/databoss-git/FP-retail-dataops-pipeline.git
cd FP-retail-dataops-pipeline
echo -e "AIRFLOW_UID=50000\nGCP_PROJECT_ID=your-project-id\nGCS_BUCKET_NAME=your-bucket-name" > .env
Gunakan kode dengan hati-hati.
2. Letakkan kredensial Service Account GCP sebagai gcp-key.json di root folder.
3. Jalankan seluruh layanan (PostgreSQL OLTP & Airflow):bash
chmod -R 777 logs dags plugins
docker compose up -d --build
Gunakan kode dengan hati-hati.
4. Isi data transaksi simulasi & akses Airflow UI (http://localhost:8080):bash
python3 src/generate_retail_data.py --date 2026-12-23 --orders 40
Gunakan kode dengan hati-hati.
