# Template Cover Letter / Email Lamaran Kerja

**Subjek:** Lamaran Posisi Data Engineer – [Nama Lengkap Anda]

Yth. Tim Rekrutmen / Hiring Manager,

Saya menulis surat ini untuk menyampaikan ketertarikan saya melamar posisi **Data Engineer** yang berfokus pada operasional data harian, pemeliharaan *pipeline*, dan dukungan analitik lintas fungsi.

Saya memahami bahwa peran ini menuntut ketelitian tinggi untuk memastikan data tersedia secara akurat sebelum jam operasional bisnis dimulai, kemampuan melakukan *root cause analysis* (RCA) dan *rerun* yang aman saat terjadi insiden, serta keahlian SQL yang efisien untuk menjawab kebutuhan tim Finance, Operasional, Produk, dan Marketing.

Untuk membuktikan kesiapan kerja saya secara nyata, saya telah membangun sistem *end-to-end* berstandar produksi pada repositori **`FP-retail-dataops-pipeline`** (`https://github.com`) yang mencakup:
1. **Keandalan Operasional & Idempotency:** Membangun *pipeline* terjadwal harian (PostgreSQL -> Python/Parquet -> Google BigQuery -> dbt) berbasis partisi tanggal (`WRITE_TRUNCATE`) sehingga proses *rerun* maupun *backfill* berjalan aman tanpa risiko duplikasi data.
2. **Quality Gate & Observability:** Menerapkan *circuit breaker* validasi integritas data di Python yang mencatat log audit ke BigQuery (`ops_pipeline_audit_log`), dipadukan dengan pengujian otomatis `dbt build` serta notifikasi *alerting* kegagalan di Apache Airflow.
3. **Dokumentasi On-Call & SQL Ad-Hoc:** Menyusun SOP pemulihan insiden (`RUNBOOK.md`) untuk penanganan kendala di luar jam kerja serta serangkaian *query* SQL kompleks (CTE & *window functions*) untuk rekonsiliasi angka keuangan dan pemantauan stok operasional.

Dengan latar belakang pendidikan Teknik Telekomunikasi, pengalaman teknis mendalam di lingkungan Linux/Docker selama lebih dari dua dekade, serta kebiasaan kerja yang terstruktur dan teliti, saya sangat siap berkontribusi menjaga stabilitas infrastruktur data harian perusahaan Anda maupun menjalani jadwal *on-call* saat dibutuhkan.

Terima kasih atas waktu dan pertimbangan Bapak/Ibu. Saya sangat menantikan kesempatan untuk berdiskusi lebih lanjut mengenai bagaimana saya dapat mendukung tim Data di perusahaan Anda.

Hormat saya,

**[Nama Lengkap Anda]**  
[Nomor Telepon / WhatsApp]  
[Link LinkedIn]  
GitHub: https://github.com
