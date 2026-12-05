# Apache Kafka Event Streaming ETL (`bronze.transactions` → `datamart_analytic.transactions`)

Proyek ini menyediakan pipeline **Realtime Event Streaming ETL** menggunakan **Python**, **Apache Kafka**, dan **PostgreSQL** untuk mengalirkan data transaksi secara terus-menerus dari tabel sumber `bronze.transactions` ke tabel target `datamart_analytic.transactions` (mendukung `INSERT` baru maupun `UPDATE` kolom seperti perubahan `status`).

---

## 1. Arsitektur & Prosedur Kerja Realtime

```mermaid
flowchart LR
    A["bronze.transactions<br/>(PostgreSQL)"] -->|"Trigger BEFORE INSERT OR UPDATE<br/>set updated_at = NOW()"| A
    A -->|"Producer Thread<br/>Keyset Polling (updated_at, txn_id)"| B["Kafka Topic:<br/>bronze.transactions (3 Partitions)"]
    B -->|"Consumer Thread<br/>Micro-batch Poll (max 500)"| C["Deduplikasi per txn_id<br/>+ Bulk Upsert (execute_values)"]
    C -->|"1 Multi-row SQL + Commit"| D["datamart_analytic.transactions<br/>(PostgreSQL)"]
```

### Detail Prosedur Eksekusi

1. **Pelacakan Perubahan Data (`updated_at` + Trigger PostgreSQL)**
   - Skrip migrasi [`src/sql/migration_transactions_updated_at.sql`](src/sql/migration_transactions_updated_at.sql) menambahkan kolom `updated_at` pada `bronze.transactions` dan `datamart_analytic.transactions`, serta indeks komposit `(updated_at, txn_id)`.
   - Trigger `trg_transactions_set_updated_at` (`BEFORE INSERT OR UPDATE`) pada `bronze.transactions` otomatis memperbarui `updated_at = NOW()` setiap kali ada baris baru (`INSERT`) atau perubahan kolom pada baris lama (`UPDATE`, misalnya `status` berubah dari `REVERSED` menjadi `COMPLETED`).

2. **Inisialisasi Topic Kafka**
   - Saat job dimulai, `EventStreamingTransactionsETL._ensure_topic()` memeriksa keberadaan topic `bronze.transactions` melalui `KafkaAdminClient`.
   - Jika belum ada, topic dibuat otomatis dengan `num_partitions=3` dan `replication_factor=1`.

3. **Penentuan Watermark Awal (`_get_initial_watermark`)**
   - Secara default (tanpa `--from-beginning`), producer membaca posisi terakhir dari target:
     ```sql
     SELECT updated_at, txn_id
     FROM datamart_analytic.transactions
     ORDER BY updated_at DESC, txn_id DESC
     LIMIT 1
     ```
   - Jika tabel target masih kosong atau flag `--from-beginning` digunakan, watermark dimulai dari `(1970-01-01 00:00:00, '')`.

4. **Producer Thread (`_run_producer`)**
   - Melakukan **keyset polling** menggunakan indeks komposit:
     ```sql
     SELECT txn_id, account_id, txn_date, txn_type, amount,
            merchant_category, channel, reference_id, status, updated_at
     FROM bronze.transactions
     WHERE (updated_at, txn_id) > (%s, %s)
     ORDER BY updated_at ASC, txn_id ASC
     LIMIT 1000
     ```
   - Setiap baris diserialisasi ke JSON (`datetime` → ISO-8601 string, `Decimal` → string agar presisi `numeric(15,2)` terjaga) lalu dikirim ke Kafka menggunakan `key=txn_id` (UTF-8). Penggunaan `txn_id` sebagai message key memastikan seluruh event untuk `txn_id` yang sama selalu masuk ke partisi yang sama.
   - Setelah satu batch terkirim dan di-`flush()`, watermark `(last_updated_at, last_txn_id)` diperbarui ke baris terakhir batch tersebut.
   - Jika tidak ada data baru (tabel sumber dan target sudah identik), producer tidak mengirim pesan apa pun ke Kafka dan menunggu selama `POLL_INTERVAL_SECONDS` (`1.0` detik) sebelum melakukan polling ulang.

5. **Consumer Thread (`_run_consumer`)**
   - Berlangganan ke topic `bronze.transactions` dengan consumer group `datamart-transactions-etl-group` dan `enable_auto_commit=False`.
   - Mengambil pesan secara **micro-batch** (`consumer.poll(timeout_ms=1000, max_records=500)`).
   - Melakukan **deduplikasi in-memory per `txn_id`** dalam satu batch (event terbaru menimpa event lama untuk `txn_id` yang sama) agar query `ON CONFLICT DO UPDATE` tidak pernah menyentuh primary key yang sama dua kali dalam satu statement.
   - Menjalankan **bulk upsert** menggunakan `psycopg2.extras.execute_values` (1 query SQL multi-row hingga 500 baris sekaligus, **bukan** satu per satu per `txn_id`):
     ```sql
     INSERT INTO datamart_analytic.transactions (...)
     VALUES (...), (...), ...
     ON CONFLICT (txn_id) DO UPDATE SET
         account_id = EXCLUDED.account_id,
         txn_date = EXCLUDED.txn_date,
         txn_type = EXCLUDED.txn_type,
         amount = EXCLUDED.amount,
         merchant_category = EXCLUDED.merchant_category,
         channel = EXCLUDED.channel,
         reference_id = EXCLUDED.reference_id,
         status = EXCLUDED.status,
         updated_at = EXCLUDED.updated_at
     ```
   - Melakukan `conn.commit()` ke PostgreSQL terlebih dahulu, lalu `consumer.commit()` ke Kafka untuk menjamin *at-least-once delivery* yang idempotent.

6. **Graceful Shutdown**
   - Menekan `Ctrl+C` (`SIGINT`) atau mengirim `SIGTERM` akan mengaktifkan `stop_event`, menghentikan loop producer & consumer dengan aman, melakukan `flush()`, dan menutup seluruh koneksi Kafka serta PostgreSQL.

---

## 2. Struktur Proyek

```text
apache-kafka-event-streaming/
├── config/
│   ├── config/
│   │   └── local.yaml                             # Konfigurasi DB PostgreSQL & Kafka
│   └── settings.py                                # Loader YAML + override environment (.env)
├── logs/                                          # Log aplikasi (app.log)
├── src/
│   ├── jobs/
│   │   ├── event_streaming_transactions_etl.py    # Job utama Kafka realtime streaming ETL
│   │   ├── report_generator.py
│   │   ├── report_pickup_by_region.py
│   │   └── sample_push_orders.py
│   ├── sql/
│   │   └── migration_transactions_updated_at.sql  # DDL kolom updated_at, trigger, dan index
│   ├── utils/                                     # Utilitas logging, helpers, date/time
│   └── main.py                                    # Entry point runner & JOB_REGISTRY
├── .env                                           # Environment variables & kredensial lokal
├── .venv/                                         # Virtual environment Python terisolasi
├── requirements.txt                               # Daftar dependensi Python
└── README.md
```

---

## 3. Prasyarat Infrastruktur (Docker)

Pastikan container berikut sudah berjalan di Docker:

| Service | Container | Port Host | Keterangan |
| :--- | :--- | :--- | :--- |
| PostgreSQL | `postgres-db` | `5432` | Database `belajar_db` (schema `bronze` & `datamart_analytic`) |
| Apache Kafka | `negarabank-kafka` | `9094` | External listener host menggunakan `localhost:9094` |
| Kafka UI | `negarabank-kafka-ui` | `8085` | Monitoring topic & consumer group di `http://localhost:8085` |

---

## 4. Setup Environment & Konfigurasi

### A. Virtual Environment (`.venv`)
Proyek ini menggunakan virtual environment terisolasi di `.venv` (Python 3.10) agar dependensi tidak tercampur dengan Python global:

```powershell
# Membuat virtual environment (jika belum ada)
py -m venv .venv

# Aktivasi di PowerShell
.\.venv\Scripts\Activate.ps1

# Instal dependensi
python -m pip install --upgrade pip
pip install -r requirements.txt
```

### B. Migrasi Database (Sekali Saja)
Jalankan migrasi SQL untuk menambahkan kolom `updated_at`, trigger, dan indeks pada PostgreSQL di Docker:

```powershell
Get-Content src\sql\migration_transactions_updated_at.sql -Raw | docker exec -i postgres-db psql -U postgres -d belajar_db
```

### C. Konfigurasi (`.env` & `config/config/local.yaml`)
- **`.env`**: berisi `ENVIRONMENT=dev`, `YAML_FILE_NAME=local.yaml`, dan `DB_PASSWORD_POST=password123`.
- **`config/config/local.yaml`**:
  - `DB_HOST_POST: 127.0.0.1`, `DB_PORT_POST: 5432`, `DB_NAME_POST: belajar_db`, `DB_USER_POST: postgres`
  - `KAFKA.BOOTSTRAP_SERVERS: localhost:9094`
  - `KAFKA.TOPIC: bronze.transactions`
  - `KAFKA.GROUP_ID: datamart-transactions-etl-group`
  - `KAFKA.PRODUCER_BATCH_SIZE: 1000`
  - `KAFKA.CONSUMER_BATCH_SIZE: 500`
  - `KAFKA.POLL_INTERVAL_SECONDS: 1.0`

---

## 5. Cara Menjalankan Job

### Melalui Entry Point Utama (`src.main`)
```powershell
.\.venv\Scripts\python.exe -m src.main --job-code EVENT_STREAMING_TRANSACTIONS
```

### Langsung ke Modul Job (Mendukung Opsi CLI Tambahan)
```powershell
# 1. Jalankan realtime streaming terus-menerus (Ctrl+C untuk berhenti)
.\.venv\Scripts\python.exe -m src.jobs.event_streaming_transactions_etl

# 2. Streaming ulang dari awal seluruh isi bronze.transactions
.\.venv\Scripts\python.exe -m src.jobs.event_streaming_transactions_etl --from-beginning

# 3. Jalankan producer saja atau consumer saja
.\.venv\Scripts\python.exe -m src.jobs.event_streaming_transactions_etl --mode producer
.\.venv\Scripts\python.exe -m src.jobs.event_streaming_transactions_etl --mode consumer

# 4. Uji coba terbatas (misalnya berhenti setelah 1 batch)
.\.venv\Scripts\python.exe -m src.jobs.event_streaming_transactions_etl --max-batches 1
```

---

## 6. Verifikasi & Monitoring

- **Cek jumlah data di PostgreSQL**:
  ```powershell
  docker exec postgres-db psql -U postgres -d belajar_db -c "SELECT COUNT(*) FROM bronze.transactions;" -c "SELECT COUNT(*) FROM datamart_analytic.transactions;"
  ```
- **Uji realtime `UPDATE`**:
  ```powershell
  docker exec postgres-db psql -U postgres -d belajar_db -c "UPDATE bronze.transactions SET status = 'COMPLETED' WHERE txn_id = 'TXN000000000002';"
  ```
  Saat job berjalan, perubahan `status` dan `updated_at` tersebut akan otomatis mengalir ke `datamart_analytic.transactions`.
- **Monitoring Kafka**: buka `http://localhost:8085` untuk melihat topic `bronze.transactions`, partisi, pesan JSON, dan status consumer group `datamart-transactions-etl-group`.
