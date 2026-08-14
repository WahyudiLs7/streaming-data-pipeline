# Streaming for Data Pipeline — Wahyudi

Real-time pipeline: **Producer (Python/Kafka) → Kafka topic `transactions` → PySpark Structured Streaming → `transactions_valid` / `transactions_dlq`**

## Arsitektur

```
producer.py --> [Kafka: transactions]
                      |
              spark_streaming_job.py
              (validasi + watermark + tumbling window)
                 /              \
   [Kafka: transactions_valid]  [Kafka: transactions_dlq]
```

Dua streaming query berjalan paralel di dalam `spark_streaming_job.py`:
- **validation_routing** — validasi 5 aturan wajib, tandai `is_valid` & `error_reason`, kirim ke topic yang sesuai, cetak `running_total` ke console.
- **tumbling_window_monitor** — hitung total transaksi per window 1 menit memakai watermark 3 menit bawaan Spark (late event otomatis tidak ikut terhitung di window yang sudah lewat).

## Cara menjalankan

### 1. Nyalakan Kafka (Docker)
```bash
docker compose up -d
```
Kafka broker aktif di `localhost:9092`. Kafka UI (untuk lihat/screenshot isi topic) di `http://localhost:8080`.

### 2. Jalankan producer
```bash
cd producer
pip install confluent-kafka
python producer.py
```

### 3. Jalankan Spark Structured Streaming job
Sesuaikan versi `spark-sql-kafka` dengan versi Spark & Scala yang kamu pakai.
```bash
cd streaming
spark-submit \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 \
  spark_streaming_job.py
```

> Kalau di Windows tanpa `spark-submit` di PATH, jalankan lewat `pyspark` yang sudah diinstall via pip, atau set `PYSPARK_SUBMIT_ARGS` dengan `--packages` yang sama sebelum menjalankan `python spark_streaming_job.py`.

### 4. Cek hasil
- Console akan menampilkan baris `timestamp=... | running_total=...` setiap microbatch (5 detik).
- Console juga menampilkan tabel `window_start | window_end | total_transaksi` setiap 10 detik (tumbling window).
- Buka Kafka UI di `http://localhost:8080` untuk melihat isi topic `transactions_valid` dan `transactions_dlq`.

## 5 Validasi yang diterapkan

| # | Validasi | Kolom error_reason |
|---|----------|---------------------|
| a | Mandatory field (`user_id`, `amount`, `timestamp`) | `missing_mandatory_field` |
| b | Type validation (timestamp harus bisa di-parse) | `invalid_timestamp_format` |
| c | Range amount (1 – 10.000.000) | `amount_out_of_range` |
| d | Source valid (`mobile`/`web`/`pos`) | `unknown_source` |
| e | Duplicate (`user_id` + `timestamp`) | `duplicate_event` |
| - | Late event (> 3 menit dari watermark) | `late_event_beyond_watermark` |

## Catatan desain & keterbatasan

Deteksi duplicate dan late event disimpan di memori driver (dictionary Python di dalam `foreachBatch`), bukan state store bawaan Spark. Ini pendekatan paling sederhana untuk kebutuhan assignment, tapi:
- **Tidak fault-tolerant** — kalau job restart, riwayat key yang sudah dilihat hilang.
- **Tidak scalable** ke banyak executor (state hanya ada di driver).

Untuk versi production, dedup sebaiknya pakai `dropDuplicatesWithinWatermark()` bawaan Spark (>=3.5) atau `applyInPandasWithState` dengan state store terdistribusi.
