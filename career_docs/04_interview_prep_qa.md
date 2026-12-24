# Panduan Wawancara Teknis & Skenario Operasional (Data Engineer / DataOps)

Dokumen ini berisi simulasi pertanyaan wawancara teknis dari *Hiring Manager* / *Senior Data Engineer* beserta kerangka jawaban berdasarkan arsitektur aktual pada repositori `FP-retail-dataops-pipeline`.

---

## 1. Skenario Insiden Pagi Hari & Root Cause Analysis (RCA)

**Pertanyaan:**
> *"Bayangkan pukul 05:30 WIB, alarm Airflow berbunyi karena pipeline harian gagal sebelum tim Finance mulai bekerja pukul 08:00 WIB. Langkah apa yang Anda lakukan secara berurutan?"*

**Poin Jawaban Ideal:**
1. **Triage & Cek Log Error:** Buka log eksekusi *task* yang gagal di Airflow UI untuk menentukan apakah kegagalan terjadi di sisi sumber (*connection timeout* / skema berubah), *quality gate* (*volume anomaly* / `NULL` pada PK), atau transformasi SQL.
2. **Komunikasi Proaktif:** Jika estimasi perbaikan lebih dari 15–20 menit, segera beri tahu tim bisnis terkait (misal Finance) agar tidak memakai angka yang belum selesai diperbarui.
3. **Isolasi & Perbaikan:** Perbaiki akar masalah (misalnya memulihkan koneksi sumber atau berkoordinasi dengan tim *backend* jika data sumber belum masuk).
4. **Idempotent Rerun & Validasi Akhir:** Jalankan *Clear Task* / *rerun* pada tanggal eksekusi terkait (aman karena menggunakan `WRITE_TRUNCATE` per partisi tanggal `table$YYYYMMDD`), lalu verifikasi tabel audit (`ops_pipeline_audit_log`) dan pastikan seluruh `dbt test` berstatus `PASS` sebelum menyatakan insiden selesai.

---

## 2. Konsep Idempotency & Pencegahan Duplikasi Data

**Pertanyaan:**
> *"Bagaimana Anda memastikan bahwa saat pipeline di-rerun manual atau dilakukan backfill 7 hari ke belakang, data di Data Warehouse tidak menjadi ganda (duplicate)?"*

**Poin Jawaban Ideal (Merujuk pada Kode Proyek):**
* **Lapisan Ingestion (`src/load_to_bigquery.py`):** Menggunakan strategi *partition overwrite* (`WRITE_TRUNCATE` pada partisi tanggal spesifik seperti `orders$20261223`), sehingga setiap kali tanggal tersebut diproses ulang, partisi lama ditimpa penuh.
* **Lapisan Transformasi (`dbt_retail_ops/models/staging/stg_orders.sql`):** Menerapkan deduplikasi menggunakan fungsi jendela `ROW_NUMBER() OVER (PARTITION BY order_id ORDER BY updated_at DESC, _extracted_at DESC)` dan memfilter `WHERE rn = 1` agar hanya status transaksi terbaru yang masuk ke *data mart*.

---

## 3. Menangani Tiket Ad-Hoc & Investigasi Selisih Angka Dashboard

**Pertanyaan:**
> *"Tim Finance melaporkan bahwa angka Net Revenue di dashboard berbeda dengan catatan database operasional. Bagaimana cara Anda menginvestigasinya?"*

**Poin Jawaban Ideal:**
1. **Samakan Definisi Metrik:** Cek `DATA_DICTIONARY` / model `mart_daily_revenue.sql` untuk memastikan filter status pesanan (`PAID` vs `PENDING`/`REFUNDED`), potongan diskon, dan *timezone* tanggal transaksi (`UTC` vs `WIB`) sudah sesuai dengan acuan Finance.
2. **Cek Keterlambatan Update (*Late-Arriving Updates*):** Pada transaksi ritel, pesanan yang dibuat kemarin (`PENDING`) sering baru dibayar hari ini (`PAID`). Di `src/extract_postgres.py`, skrip menarik data berdasarkan `created_at` maupun `updated_at` untuk menangkap perubahan status tersebut.
3. **Jalankan Query Rekonsiliasi:** Bandingkan agregat harian per metode pembayaran antara tabel sumber PostgreSQL dan tabel `retail_marts.mart_daily_revenue` di BigQuery (seperti pada `sql_adhoc_tickets/ticket_01_finance_reconcile.sql`).

---

## 4. Optimasi Query SQL & Efisiensi Biaya BigQuery

**Pertanyaan:**
> *"Bagaimana kebiasaan Anda saat menulis query SQL ad-hoc di BigQuery agar cepat dan tidak boros kuota pemindaian data (bytes processed)?"*

**Poin Jawaban Ideal:**
* **Hindari `SELECT *`:** Selalu sebutkan kolom spesifik yang dibutuhkan karena BigQuery menyimpan data dalam format kolumnar (*columnar storage*).
* **Gunakan Partition Pruning:** Selalu sertakan filter pada kolom partisi tanggal (`WHERE order_date BETWEEN ...`) di awal CTE sebelum melakukan `JOIN`.
* **Gunakan CTE & Window Functions Secara Efisien:** Pecah logika kompleks menggunakan CTE (`WITH`) agar mudah dibaca dan di-debug rekan tim, serta gunakan fungsi seperti `LAG()` atau `ROW_NUMBER()` untuk menghindari *self-join* yang berat.

---

## 5. Kesiapan On-Call & Latar Belakang Non-S1 IT

**Pertanyaan:**
> *"Posisi ini membutuhkan ketelitian tinggi untuk operasional harian dan kesiapan on-call di luar jam kerja, sementara latar belakang Anda adalah D3 Telekomunikasi dan bukan dari industri IT formal sebelumnya. Apa yang membuat Anda yakin cocok?"*

**Poin Jawaban Ideal:**
* **Kedisiplinan Eksekusi & Ketelitian:** Pengalaman mengelola pekerjaan teknis dan lapangan dengan standar presisi tinggi melatih saya untuk bekerja sistematis, mengikuti prosedur (*runbook*), dan tidak panik saat menghadapi masalah mendesak.
* **Fondasi Linux & Troubleshooting:** Lebih dari 20 tahun terbiasa mengoperasikan dan melakukan *troubleshooting* di ekosistem Linux membuat saya nyaman bekerja dengan log server, Docker, CLI, dan skrip otomasi saat bertugas *on-call*.
* **Bukti Kerja Nyata:** Seluruh keterampilan yang diminta lowongan ini sudah saya bangun dan uji secara mandiri dari nol hingga berjalan di lingkungan *cloud* pada repositori `FP-retail-dataops-pipeline`.
