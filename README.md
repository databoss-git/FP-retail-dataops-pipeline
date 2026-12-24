# Retail DataOps Pipeline (`FP-retail-dataops-pipeline`)

**Production-grade idempotent ELT pipeline** dengan pengecekan kualitas data otomatis (*data quality gates*), pemantauan SLA harian, notifikasi kegagalan (*failure alerting*), pencatatan log audit metadata, serta panduan pemulihan insiden (*incident runbook*).

Proyek ini dirancang untuk mencerminkan standar operasional harian seorang **Data Engineer / Data Operations (DataOps)** dalam memastikan ketersediaan dan akurasi data sebelum jam operasional bisnis dimulai.

---

## Arsitektur Sistem

```text
[PostgreSQL OLTP] ──(Python Incremental Extract)──▶ [GCS / Local Staging (Parquet)]
                                                                │
                                                    (Data Quality Gate & Load)
                                                                │
                                                                ▼
[BI / Ad-Hoc SQL] ◀──(dbt Build & Automated Tests)─── [Google BigQuery (Raw & Marts)]
                                                                │
                                                    [Airflow SLA & Webhook Alerting]
```

> **Mode BigQuery Sandbox:** Untuk menjalankan pipeline ini secara gratis tanpa akun billing aktif, lihat detail adaptasi arsitektur, strategi *batch load* lokal, dan perbandingan dengan mode produksi di [`docs/career_docs/README.md`](docs/career_docs/README.md).

### Tech Stack
* **Orchestration & Monitoring:** Apache Airflow 2.9 (`LocalExecutor`, SLA Monitoring, Failure Callbacks)
* **Ingestion & Quality Gate:** Python 3.11 (`Pandas`, `PyArrow`, `Psycopg2`, `Requests`)
* **Data Lake & Warehouse:** Google Cloud Storage / Local Staging (Parquet terpartisi `dt=YYYY-MM-DD`) & Google BigQuery
* **Data Transformation & Testing:** dbt Core (`dbt-bigquery`)
* **Infrastructure:** Docker & Docker Compose

---

## Fitur Utama Standar Produksi

1. **100% Idempotent Pipeline (Aman saat Rerun & Backfill)**
   * Ekstraksi menimpa partisi tanggal spesifik (`raw/<table>/dt=YYYY-MM-DD/`).
   * Pemuatan ke BigQuery via `src/load_to_bigquery.py` menggunakan `WRITE_TRUNCATE` berbasis partisi (`table$YYYYMMDD`) dan deduplikasi `ROW_NUMBER()` di lapisan `staging` dbt.
2. **Automated Data Quality Gate & Audit Logging**
   * Sebelum data dimuat ke Data Warehouse, `src/data_quality_gate.py` bertindak sebagai *circuit breaker* untuk memvalidasi kelengkapan baris dan integritas *Primary Key*, lalu mencatat hasilnya ke tabel `retail_ops_meta.ops_pipeline_audit_log`.
   * Pengujian lanjutan dijalankan via `dbt build` (`unique`, `not_null`, `accepted_values`).
3. **Proactive Alerting & Operational Runbook**
   * Dilengkapi konfigurasi `on_failure_callback` dan `sla` pada Airflow serta SOP pemulihan insiden lengkap di [`docs/RUNBOOK.md`](docs/RUNBOOK.md).
4. **Cross-Functional SQL Ad-Hoc Tickets**
   * Menyediakan studi kasus penyelesaian tiket lintas divisi (Finance, Operasional, Produk) yang teroptimasi di folder [`sql_adhoc_tickets/`](sql_adhoc_tickets/).

---

## Struktur Repositori

```text
FP-retail-dataops-pipeline/
├── dags/
│   └── daily_retail_ops_elt.py          # DAG utama terjadwal 05:00 WIB + SLA & Failure Alerting
├── src/
│   ├── generate_retail_data.py          # Generator transaksi OLTP PostgreSQL + simulasi update H-1
│   ├── extract_postgres.py              # Ekstraksi inkremental PostgreSQL ke Parquet
│   ├── data_quality_gate.py             # Validasi kualitas data & pencatatan audit log BigQuery
│   └── load_to_bigquery.py              # Pemuatan data Parquet terpartisi ke BigQuery
├── dbt_retail_ops/
│   ├── models/
│   │   ├── staging/stg_orders.sql       # Pembersihan & deduplikasi transaksi
│   │   └── marts/
│   │       ├── mart_daily_revenue.sql   # Data mart pendapatan harian tim Finance
│   │       └── schema.yml               # Kontrak pengujian kualitas data otomatis
│   ├── dbt_project.yml
│   └── profiles.yml
├── sql_adhoc_tickets/                   # Kumpulan query tiket ad-hoc lintas divisi
│   ├── ticket_01_finance_reconcile.sql
│   ├── ticket_02_ops_stockout_alert.sql
│   └── ticket_03_product_retention.sql
├── docs/
│   ├── RUNBOOK.md                       # Panduan on-call, RCA, dan prosedur rerun/backfill
│   └── career_docs/
│       ├── README.md                    # Dokumentasi arsitektur mode BigQuery Sandbox & trade-offs
│       ├── 01_vacancy_analysis.md       # Analisis kebutuhan posisi DataOps / Data Engineer
│       ├── 02_cv_project_bullets.md     # Poin pencapaian proyek untuk CV
│       ├── 03_cover_letter_template.md  # Template surat lamaran kerja
│       └── 04_interview_prep_qa.md      # Tanya jawab persiapan wawancara teknis
├── Dockerfile
├── docker-compose.yml
└── requirements.txt
```

---

## Cara Menjalankan & Menghentikan Layanan (Start & Stop)

### A. Persiapan Awal (Hanya Sekali)
1. **Clone repositori & siapkan file environment (`.env`):**
   ```bash
   git clone https://github.com
   cd FP-retail-dataops-pipeline
   echo -e "AIRFLOW_UID=50000\nGCP_PROJECT_ID=your-project-id\nGCS_BUCKET_NAME=your-bucket-name" > .env
   ```
2. **Letakkan kredensial Service Account GCP** sebagai `gcp-key.json` di folder utama (*root*).
3. **Atur izin folder Airflow:**
   ```bash
   mkdir -p logs dags plugins
   chmod -R 777 logs dags plugins
   ```

### B. Menjalankan Layanan (Start)
1. **Jalankan seluruh container (PostgreSQL OLTP & Airflow):**
   ```bash
   docker compose up -d --build
   ```
2. **Isi data transaksi simulasi ke PostgreSQL OLTP:**
   ```bash
   python3 src/generate_retail_data.py --date 2026-12-23 --orders 40
   ```
3. **Akses Airflow Web UI:**
   * Buka browser ke `http://localhost:8080` (Login default: `airflow` / `airflow`).
   * Aktifkan (*unpause*) DAG `daily_retail_ops_elt` untuk memulai eksekusi pipeline.

### C. Menghentikan Layanan (Stop)
* **Hentikan container sementara (data database tetap tersimpan):**
  ```bash
  docker compose down
  ```
* **Hentikan container & hapus seluruh volume database (reset bersih dari awal):**
  ```bash
  docker compose down -v
  ```
