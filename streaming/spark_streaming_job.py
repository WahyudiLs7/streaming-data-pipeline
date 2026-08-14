import json
from datetime import datetime, timedelta, timezone
 
from confluent_kafka import Producer
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, from_json, to_timestamp, lit, when, window, count as _count
)
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, BooleanType
 
KAFKA_BOOTSTRAP = "localhost:9092"
TOPIC_SOURCE = "transactions"
TOPIC_VALID = "transactions_valid"
TOPIC_DLQ = "transactions_dlq"
WATERMARK_DELAY = "3 minutes"
VALID_SOURCES = ["mobile", "web", "pos"]
 
spark = (
    SparkSession.builder
    .appName("StreamingDataPipeline-Wahyudi")
    .config("spark.sql.shuffle.partitions", "4")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")
 
schema = StructType([
    StructField("user_id", StringType(), True),
    StructField("amount", DoubleType(), True),
    StructField("timestamp", StringType(), True),
    StructField("source", StringType(), True),
])
 
output_schema = StructType([
    StructField("user_id", StringType(), True),
    StructField("amount", DoubleType(), True),
    StructField("timestamp", StringType(), True),
    StructField("source", StringType(), True),
    StructField("is_valid", BooleanType(), True),
    StructField("error_reason", StringType(), True),
])
 
raw = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
    .option("subscribe", TOPIC_SOURCE)
    .option("startingOffsets", "earliest")
    .load()
)
 
parsed = raw.select(
    from_json(col("value").cast("string"), schema).alias("data")
).select("data.*")
 
parsed = parsed.withColumn("event_time", to_timestamp(col("timestamp")))
 
# ---------------------------------------------------------------------
# 2. Validasi a-d (stateless, bisa langsung dihitung per baris)
# ---------------------------------------------------------------------
validated = (
    parsed
    .withColumn(
        "err_mandatory",
        when(
            col("user_id").isNull() | col("amount").isNull() | col("timestamp").isNull(),
            lit("missing_mandatory_field"),
        ),
    )
    .withColumn(
        "err_type",
        when(col("event_time").isNull(), lit("invalid_timestamp_format")),
    )
    .withColumn(
        "err_range",
        when(
            col("amount").isNotNull() & ((col("amount") < 1) | (col("amount") > 10_000_000)),
            lit("amount_out_of_range"),
        ),
    )
    .withColumn(
        "err_source",
        when(~col("source").isin(VALID_SOURCES), lit("unknown_source")),
    )
)
 
# ---------------------------------------------------------------------
# QUERY B: Tumbling window monitoring (pakai watermark asli Spark)
# Late event yang lewat watermark otomatis di-drop dari agregasi ini,
# jadi window count di sini konsisten dengan mekanisme watermark.
# ---------------------------------------------------------------------
windowed_counts = (
    parsed
    .withWatermark("event_time", WATERMARK_DELAY)
    .groupBy(window(col("event_time"), "1 minute"))
    .agg(_count(lit(1)).alias("total_transaksi"))
    .select(
        col("window.start").alias("window_start"),
        col("window.end").alias("window_end"),
        "total_transaksi",
    )
)
 
window_query = (
    windowed_counts.writeStream
    .outputMode("update")
    .format("console")
    .option("truncate", "false")
    .option("checkpointLocation", "/tmp/spark-checkpoints/window_monitor")
    .queryName("tumbling_window_monitor")
    .trigger(processingTime="10 seconds")
    .start()
)
 
# Satu instance Producer dipakai untuk semua batch (dibuat sekali di driver)
_kafka_producer = Producer({"bootstrap.servers": KAFKA_BOOTSTRAP})
 
# ---------------------------------------------------------------------
# QUERY A: Validasi e (duplicate) + late detection + routing + running_total
# ---------------------------------------------------------------------
_state = {
    "seen_keys": set(),       # (user_id, timestamp) yang sudah pernah masuk
    "max_event_time": None,   # event_time terbesar yang pernah dilihat
    "running_total": 0,       # total kumulatif transaksi VALID
}
 
 
def process_batch(batch_df, batch_id):
    if batch_df.isEmpty():
        return
 
    rows = batch_df.collect()
    valid_records, dlq_records = [], []
 
    for r in rows:
        d = r.asDict()
        errors = [d.get("err_mandatory"), d.get("err_type"), d.get("err_range"), d.get("err_source")]
 
        # e. duplicate detection (user_id + timestamp)
        key = (d.get("user_id"), d.get("timestamp"))
        if key in _state["seen_keys"]:
            errors.append("duplicate_event")
        else:
            _state["seen_keys"].add(key)
 
        # late event > watermark (3 menit) -> invalid, masuk DLQ
        evt_time = d.get("event_time")
        if evt_time is not None:
            max_seen = _state["max_event_time"]
            if max_seen is not None and evt_time < max_seen - timedelta(minutes=3):
                errors.append("late_event_beyond_watermark")
            if max_seen is None or evt_time > max_seen:
                _state["max_event_time"] = evt_time
 
        errors = [e for e in errors if e]
        is_valid = len(errors) == 0
        error_reason = ";".join(errors) if errors else None
 
        payload = {
            "user_id": d.get("user_id"),
            "amount": d.get("amount"),
            "timestamp": d.get("timestamp"),
            "source": d.get("source"),
            "is_valid": is_valid,
            "error_reason": error_reason,
        }
 
        if is_valid:
            _state["running_total"] += 1
            valid_records.append(payload)
        else:
            dlq_records.append(payload)
 
    # jaga memory driver supaya set tidak tumbuh tanpa batas
    if len(_state["seen_keys"]) > 20_000:
        _state["seen_keys"] = set(list(_state["seen_keys"])[-10_000:])
 
    def _delivery_report(err, msg):
        if err is not None:
            print(f"[KAFKA WRITE ERROR] {err}")
 
    for record in valid_records:
        _kafka_producer.produce(
            TOPIC_VALID,
            key=record.get("user_id"),
            value=json.dumps(record),
            callback=_delivery_report,
        )
 
    for record in dlq_records:
        _kafka_producer.produce(
            TOPIC_DLQ,
            key=record.get("user_id"),
            value=json.dumps(record),
            callback=_delivery_report,
        )
 
    _kafka_producer.flush()
 
    now_str = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    print(
        f"timestamp={now_str} | batch_id={batch_id} | "
        f"valid={len(valid_records)} | invalid={len(dlq_records)} | "
        f"running_total={_state['running_total']}"
    )
 
 
validation_query = (
    validated.writeStream
    .foreachBatch(process_batch)
    .outputMode("append")
    .queryName("validation_routing")
    .option("checkpointLocation", "/tmp/spark-checkpoints/validation_routing")
    .trigger(processingTime="5 seconds")
    .start()
)
 
spark.streams.awaitAnyTermination()