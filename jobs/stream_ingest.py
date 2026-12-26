#!/usr/bin/env python3
"""
Mini Project Modul 15 - Skenario Streaming (Opsi C) - FASE 1 + 2 + 3
Kafka (topic transactions) --> Spark Structured Streaming --> HDFS (Parquet)

Tiga query berjalan dalam SATU aplikasi Spark di YARN:
  raw      : setiap pesan Kafka disimpan APA ADANYA (partition, offset, value) -> bukti tanpa data hilang
  parsed   : pesan JSON valid -> kolom bertipe, duplikat dibuang (dropDuplicates + watermark 1 hari)
  rejected : pesan yang tidak bisa di-parse -> karantina (tidak dibuang diam-diam)

Keandalan:
  - offset Kafka dicatat di checkpoint HDFS  -> job mati lalu dijalankan ulang melanjutkan tepat di tempat berhenti
  - sink file Parquet mencatat batch yang selesai di _spark_metadata -> exactly-once ke HDFS
  - failOnDataLoss=true -> job GAGAL (bukan diam) bila Kafka kehilangan data yang belum dibaca

Contoh:
  spark-submit --jars <4 jar kafka> stream_ingest.py --mode live --idle-exit 60
"""
import argparse
import sys
import time

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import (LongType, IntegerType, StringType, StructField, StructType)

ap = argparse.ArgumentParser()
ap.add_argument("--source", choices=["kafka", "files"], default="kafka", help="'files' hanya untuk uji tanpa Kafka")
ap.add_argument("--topic", default="transactions")
ap.add_argument("--bootstrap", default="kafka:9092")
ap.add_argument("--input", help="folder teks (khusus --source files)")
ap.add_argument("--base", default="hdfs://master:8020/user/praktikan/miniproject")
ap.add_argument("--mode", choices=["live", "drain"], default="live",
                help="live: micro-batch terus-menerus; drain: proses semua yang ada lalu berhenti")
ap.add_argument("--trigger-sec", type=int, default=10)
ap.add_argument("--max-offsets", type=int, default=5000, help="batas pesan per micro-batch")
ap.add_argument("--idle-exit", type=int, default=60, help="mode live: berhenti bila tak ada data baru selama N detik")
ap.add_argument("--wait-first", type=int, default=900, help="mode live: batas tunggu data pertama (detik)")
ap.add_argument("--master", default=None, help="hanya untuk uji lokal, mis. local[2]")
a = ap.parse_args()

builder = (SparkSession.builder.appName("stream_ingest_transactions")
           .config("spark.sql.shuffle.partitions", "4")          # default 200 = 200 file state per batch
           .config("spark.sql.session.timeZone", "UTC")
           .config("spark.sql.streaming.stopGracefullyOnShutdown", "true"))
if a.master:
    builder = builder.master(a.master)
spark = builder.getOrCreate()
spark.sparkContext.setLogLevel("WARN")

# ---------------------------------------------------------------- sumber
if a.source == "kafka":
    src = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", a.bootstrap)
           .option("subscribe", a.topic)
           .option("startingOffsets", "earliest")
           .option("failOnDataLoss", "true")
           .option("maxOffsetsPerTrigger", a.max_offsets)
           .load()
           .select(F.col("partition"), F.col("offset"), F.col("timestamp").alias("kafka_ts"),
                   F.col("value").cast("string").alias("value")))
else:
    src = (spark.readStream.format("text").option("maxFilesPerTrigger", 1).load(a.input)
           .select(F.lit(0).alias("partition"), (F.rand() * 1e15).cast("long").alias("offset"),
                   F.current_timestamp().alias("kafka_ts"), F.col("value")))

# ---------------------------------------------------------------- 1) RAW
raw = src.withColumn("ingest_ts", F.current_timestamp())

# ---------------------------------------------------------------- 2) PARSE
schema = StructType([
    StructField("event_id", StringType()), StructField("event_time", StringType()),
    StructField("customer_id", StringType()), StructField("product_id", StringType()),
    StructField("category", StringType()), StructField("region", StringType()),
    StructField("qty", IntegerType()), StructField("amount", LongType()),
    StructField("payment_method", StringType()), StructField("channel", StringType()),
    StructField("status", StringType()), StructField("latency_ms", IntegerType()),
    StructField("_corrupt_record", StringType()),
])
j = F.from_json("value", schema, {"mode": "PERMISSIVE", "columnNameOfCorruptRecord": "_corrupt_record"})
parsed_all = src.select("partition", "offset", "kafka_ts", "value", j.alias("j"))
is_valid = F.col("j._corrupt_record").isNull() & F.col("j.event_id").isNotNull()

valid = (parsed_all.where(is_valid)
         .select("partition", "offset", "kafka_ts", "j.*").drop("_corrupt_record")
         .withColumn("event_time", F.to_timestamp("event_time", "yyyy-MM-dd HH:mm:ss"))
         .withColumn("ingest_ts", F.current_timestamp()))
# Watermark 1 hari harus > ketidakurutan waktu-event antar partisi (di data ini < ~8 jam, saat malam sepi)
parsed = valid.withWatermark("event_time", "1 day").dropDuplicates(["event_id", "event_time"])

# ---------------------------------------------------------------- 3) REJECTED
rejected = (parsed_all.where(~is_valid)
            .select("partition", "offset", "kafka_ts", "value",
                    F.when(F.col("j._corrupt_record").isNotNull(), F.lit("PARSE_ERROR"))
                     .otherwise(F.lit("EVENT_ID_KOSONG")).alias("reason"))
            .withColumn("ingest_ts", F.current_timestamp()))

trig = ({"processingTime": f"{a.trigger_sec} seconds"} if a.mode == "live" else {"availableNow": True})


def start(df, name):
    return (df.writeStream.format("parquet")
            .option("path", f"{a.base}/stream/{name}")
            .option("checkpointLocation", f"{a.base}/_chk/stream_{name}")
            .outputMode("append").queryName(name).trigger(**trig).start())


queries = [start(raw, "raw"), start(parsed, "parsed"), start(rejected, "rejected")]
print(f"[STREAM] 3 query aktif (mode={a.mode}, sumber={a.source}). Tekan Ctrl+C untuk uji 'job mati'.", flush=True)

t_start = time.time()
if a.mode == "drain":
    for q in queries:
        q.awaitTermination()
else:
    seen = set()
    rows_total = 0
    last_activity = time.time()
    reported = 0
    while True:
        time.sleep(5)
        for q in queries:
            if not q.isActive:
                exc = q.exception()
                raise RuntimeError(f"query {q.name} berhenti: {exc}")
            for p in q.recentProgress:
                key = (q.name, p["batchId"])
                if key not in seen:
                    seen.add(key)
                    if p["numInputRows"] > 0:
                        rows_total += p["numInputRows"]
                        last_activity = time.time()
        if time.time() - reported > 20:
            reported = time.time()
            print(f"[STREAM] t={time.time() - t_start:5.0f}s  batch raw selesai={len([k for k in seen if k[0]=='raw'])}  "
                  f"baris diproses (3 query)={rows_total}", flush=True)
        if rows_total == 0:
            if time.time() - t_start > a.wait_first:
                print("[STREAM] tidak ada data sama sekali, berhenti.", flush=True)
                break
            continue
        idle = time.time() - last_activity
        busy = any(q.status["isTriggerActive"] for q in queries)
        if idle >= a.idle_exit and not busy:
            print(f"[STREAM] tidak ada data baru {idle:.0f} detik -> berhenti rapi.", flush=True)
            break
    for q in queries:
        q.stop()

print(f"[STREAM] selesai dalam {time.time() - t_start:.0f} detik. Jalankan stream_audit.py untuk rekonsiliasi.", flush=True)
spark.stop()
