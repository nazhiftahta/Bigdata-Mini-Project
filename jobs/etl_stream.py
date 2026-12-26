#!/usr/bin/env python3
"""
Mini Project Modul 15 - Skenario Streaming (Opsi C) - FASE 2 (ETL PySpark) + FASE 3 (Loading Parquet)
Membaca hasil pendaratan streaming (HDFS stream/parsed) -> membersihkan -> mart per jam -> HDFS Parquet.

Masukan : <base>/stream/parsed
Keluaran: <base>/stream_output/{events_clean, mart_hourly, mart_payment, mart_channel, mart_region, mart_category}
          <base>/stream_etl_rejected   (karantina aturan bisnis; tidak ada baris yang dibuang diam-diam)

Aturan bisnis: amount harus > 0; qty > 0; status SUCCESS/FAILED/PENDING; latency >= 0.
Pembersihan  : de-dup defensif per event_id, kategori dirapikan + dipaksa sesuai awalan product_id,
               region NULL -> 'Tidak Diketahui'.
Audit        : kekekalan baris + pencocokan 168 jam dengan manifest generator.
Jalankan     : spark-submit /home/praktikan/jobs/etl_stream.py
"""
import argparse
import json
import sys
import time

from pyspark.sql import SparkSession, Window, functions as F

ap = argparse.ArgumentParser()
ap.add_argument("--base", default="hdfs://master:8020/user/praktikan/miniproject")
ap.add_argument("--manifest", default="/home/praktikan/data/stream_manifest.json")
ap.add_argument("--master", default=None, help="hanya uji lokal")
a = ap.parse_args()

b = (SparkSession.builder.appName("etl_stream_hourly")
     .config("spark.sql.shuffle.partitions", "8").config("spark.sql.session.timeZone", "UTC"))
if a.master:
    b = b.master(a.master)
spark = b.getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
T0 = time.time()
m = json.load(open(a.manifest, encoding="utf-8"))
SRC, OUT, REJ = f"{a.base}/stream/parsed", f"{a.base}/stream_output", f"{a.base}/stream_etl_rejected"


def log(msg):
    print(f"[ETL-S] {msg}", flush=True)


# ------------------------------------------------------------------ 1. BACA
ev = spark.read.parquet(SRC)
n_in = ev.count()
log(f"masukan parsed = {n_in} baris")

# ------------------------------------------------------------------ 2. DE-DUP DEFENSIF
w = Window.partitionBy("event_id").orderBy("partition", "offset")
ev = ev.withColumn("_rn", F.row_number().over(w))
n_dup = ev.where(F.col("_rn") > 1).count()
ev = ev.where(F.col("_rn") == 1).drop("_rn")
log(f"duplikat event_id yang lolos dari streaming = {n_dup}")

# ------------------------------------------------------------------ 3. PEMBERSIHAN TEKS
cat_ref = spark.createDataFrame(
    [("ELK", "Elektronik"), ("FSH", "Fashion"), ("MKN", "Makanan Minuman"), ("PRS", "Perawatan Pribadi"),
     ("RMT", "Rumah Tangga"), ("OLR", "Olahraga"), ("BKU", "Buku Alat Tulis"), ("MNN", "Mainan")],
    ["prefix", "category_ref"])

norm_cat = F.initcap(F.trim(F.regexp_replace("category", r"\s+", " ")))
n_cat_fixed = ev.where(F.col("category") != norm_cat).count()
n_region_null = ev.where(F.col("region").isNull() | (F.trim("region") == "")).count()

ev = (ev.withColumn("category", norm_cat)
        .withColumn("prefix", F.substring_index("product_id", "-", 1))
        .join(F.broadcast(cat_ref), "prefix", "left"))
n_cat_conflict = ev.where(F.col("category_ref").isNotNull() & (F.col("category") != F.col("category_ref"))).count()
ev = (ev.withColumn("category", F.coalesce("category_ref", "category")).drop("prefix", "category_ref")
        .withColumn("region", F.when(F.col("region").isNull() | (F.trim("region") == ""), F.lit("Tidak Diketahui"))
                               .otherwise(F.trim("region")))
        .withColumn("payment_method", F.trim("payment_method"))
        .withColumn("channel", F.trim("channel"))
        .withColumn("status", F.upper(F.trim("status"))))
log(f"kategori dirapikan = {n_cat_fixed}, konflik dengan awalan product_id = {n_cat_conflict}, region NULL diisi = {n_region_null}")

# ------------------------------------------------------------------ 4. KARANTINA ATURAN BISNIS
reason = (F.when(F.col("amount").isNull(), "AMOUNT_NULL")
           .when(F.col("amount") <= 0, "AMOUNT_TIDAK_VALID")
           .when(F.col("qty").isNull() | (F.col("qty") <= 0), "QTY_TIDAK_VALID")
           .when(~F.col("status").isin("SUCCESS", "FAILED", "PENDING"), "STATUS_TIDAK_VALID")
           .when(F.col("latency_ms").isNull() | (F.col("latency_ms") < 0), "LATENCY_TIDAK_VALID"))
ev = ev.withColumn("reject_reason", reason).cache()
good = ev.where(F.col("reject_reason").isNull()).drop("reject_reason")
bad = ev.where(F.col("reject_reason").isNotNull())
n_good, n_bad = good.count(), bad.count()
rej_reasons = {r["reject_reason"]: r["count"] for r in bad.groupBy("reject_reason").count().collect()}
log(f"lolos = {n_good}, dikarantina = {n_bad} {rej_reasons}")

# ------------------------------------------------------------------ 5. TURUNAN
good = (good
        .withColumn("event_hour", F.date_trunc("hour", "event_time"))
        .withColumn("event_date", F.to_date("event_time"))
        .withColumn("hour_of_day", F.hour("event_time"))
        .withColumn("day_name", F.expr("elt(dayofweek(event_time), 'Minggu','Senin','Selasa','Rabu','Kamis','Jumat','Sabtu')"))
        .withColumn("is_weekend", F.dayofweek("event_time").isin(1, 7))
        .withColumn("is_success", (F.col("status") == "SUCCESS").cast("int"))
        .withColumn("is_failed", (F.col("status") == "FAILED").cast("int"))
        .withColumn("is_pending", (F.col("status") == "PENDING").cast("int"))
        .withColumn("revenue", F.when(F.col("status") == "SUCCESS", F.col("amount")).otherwise(F.lit(0)))
        .withColumn("latency_band", F.when(F.col("latency_ms") < 200, "Cepat (<200 ms)")
                                     .when(F.col("latency_ms") < 500, "Normal (200-499 ms)")
                                     .otherwise("Lambat (>=500 ms)")))


# ------------------------------------------------------------------ 6. MART
def agg_common(df, *keys):
    return df.groupBy(*keys).agg(
        F.count("*").alias("events"),
        F.sum("is_success").alias("success"), F.sum("is_failed").alias("failed"), F.sum("is_pending").alias("pending"),
        F.sum("revenue").alias("revenue"),
        F.round(F.avg("latency_ms"), 1).alias("avg_latency_ms"),
        F.expr("percentile_approx(latency_ms, 0.95)").alias("p95_latency_ms"),
    ).withColumn("failure_rate_pct", F.round(F.col("failed") / F.col("events") * 100, 2))


w_time = Window.orderBy("event_hour")
w_hod = Window.partitionBy("hour_of_day")
mart_hourly = (agg_common(good, "event_hour")
               .withColumn("unique_customers", F.lit(None).cast("long"))
               .drop("unique_customers")
               .join(good.groupBy("event_hour").agg(F.countDistinct("customer_id").alias("unique_customers")), "event_hour")
               .withColumn("event_date", F.to_date("event_hour"))
               .withColumn("hour_of_day", F.hour("event_hour"))
               .withColumn("day_name", F.expr("elt(dayofweek(event_hour), 'Minggu','Senin','Selasa','Rabu','Kamis','Jumat','Sabtu')"))
               .withColumn("avg_ticket", F.round(F.col("revenue") / F.greatest(F.col("success"), F.lit(1)), 0))
               .withColumn("events_prev_hour", F.lag("events").over(w_time))
               .withColumn("events_change_pct", F.round((F.col("events") - F.col("events_prev_hour")) / F.col("events_prev_hour") * 100, 1))
               .withColumn("events_ma6h", F.round(F.avg("events").over(w_time.rowsBetween(-5, 0)), 1))
               .withColumn("typical_events_for_hour", F.round(F.avg("events").over(w_hod), 1))
               .withColumn("ratio_vs_typical", F.round(F.col("events") / F.col("typical_events_for_hour"), 2))
               .withColumn("is_failure_spike", (F.col("events") >= 50) & (F.col("failure_rate_pct") >= 10))
               .withColumn("is_traffic_surge", (F.col("events") >= 100) & (F.col("ratio_vs_typical") >= 2.0))
               .withColumn("is_anomaly", F.col("is_failure_spike") | F.col("is_traffic_surge")))

w_all = Window.partitionBy()
w_rank = Window.orderBy(F.desc("revenue"))
mart_payment = (agg_common(good, "payment_method")
                .withColumn("share_events_pct", F.round(F.col("events") / F.sum("events").over(w_all) * 100, 2))
                .withColumn("share_revenue_pct", F.round(F.col("revenue") / F.sum("revenue").over(w_all) * 100, 2))
                .withColumn("rank_revenue", F.dense_rank().over(w_rank)))
mart_channel = (agg_common(good, "channel")
                .withColumn("share_events_pct", F.round(F.col("events") / F.sum("events").over(w_all) * 100, 2))
                .withColumn("share_revenue_pct", F.round(F.col("revenue") / F.sum("revenue").over(w_all) * 100, 2)))
mart_region = (agg_common(good, "region")
               .withColumn("share_revenue_pct", F.round(F.col("revenue") / F.sum("revenue").over(w_all) * 100, 2))
               .withColumn("rank_revenue", F.dense_rank().over(w_rank)))
mart_category = (agg_common(good, "category")
                 .withColumn("share_revenue_pct", F.round(F.col("revenue") / F.sum("revenue").over(w_all) * 100, 2))
                 .withColumn("rank_revenue", F.dense_rank().over(w_rank)))

# ------------------------------------------------------------------ 7. TULIS PARQUET
good.write.mode("overwrite").partitionBy("event_date").parquet(f"{OUT}/events_clean")
for name, df in [("mart_hourly", mart_hourly), ("mart_payment", mart_payment), ("mart_channel", mart_channel),
                 ("mart_region", mart_region), ("mart_category", mart_category)]:
    df.coalesce(1).write.mode("overwrite").parquet(f"{OUT}/{name}")
bad.drop("kafka_ts", "ingest_ts").write.mode("overwrite").parquet(REJ)
log("semua Parquet ditulis ke " + OUT)

# ------------------------------------------------------------------ 8. AUDIT (baca ulang dari HDFS)
r_good = spark.read.parquet(f"{OUT}/events_clean")
r_h = spark.read.parquet(f"{OUT}/mart_hourly")
r_rej = spark.read.parquet(REJ)
checks = []


def chk(name, got, exp):
    checks.append((name, got, exp, got == exp))


chk("KEKEKALAN parsed = lolos + karantina + duplikat", n_in, n_good + n_bad + n_dup)
chk("duplikat lolos dari streaming", n_dup, 0)
chk("events_clean (baca ulang) = lolos", r_good.count(), n_good)
chk("karantina (baca ulang) = karantina", r_rej.count(), n_bad)
chk("lolos = manifest.clean_expected", n_good, m["clean_expected"])
chk("karantina AMOUNT_NULL = manifest", rej_reasons.get("AMOUNT_NULL", 0), m["amount_null"])
chk("karantina AMOUNT_TIDAK_VALID = manifest", rej_reasons.get("AMOUNT_TIDAK_VALID", 0), m["amount_bad"])
chk("kategori dirapikan = manifest.category_messy", n_cat_fixed, m["category_messy"])
chk("konflik kategori vs awalan product_id", n_cat_conflict, 0)
chk("region NULL diisi = manifest.region_null", n_region_null, m["region_null"])
chk("event_id unik di events_clean", r_good.select("event_id").distinct().count(), n_good)
null_cnt = r_good.select([F.sum(F.col(c).isNull().cast("int")).alias(c) for c in
                          ["event_id", "event_time", "category", "region", "amount", "status", "payment_method", "channel"]]).first()
chk("NULL pada kolom kunci events_clean", sum(null_cnt[c] or 0 for c in null_cnt.__fields__), 0)
chk("kategori distinct", r_good.select("category").distinct().count(), 8)
chk("region distinct (8 + 'Tidak Diketahui')", r_good.select("region").distinct().count(), 9)
chk("mart_hourly: jumlah jam", r_h.count(), len(m["hourly"]))
chk("mart_hourly: SUM(events) = lolos", r_h.select(F.sum("events")).first()[0], n_good)
chk("mart_hourly: SUM(revenue) = manifest", r_h.select(F.sum("revenue")).first()[0], m["revenue_success_clean"])

mh = spark.createDataFrame([(x["hour"], x["events"], x["success"], x["failed"], x["pending"], x["revenue"]) for x in m["hourly"]],
                           ["hour", "m_events", "m_success", "m_failed", "m_pending", "m_revenue"])
cmp = (r_h.withColumn("hour", F.date_format("event_hour", "yyyy-MM-dd HH:mm:ss")).join(mh, "hour", "full_outer"))
mism = cmp.where((F.col("events") != F.col("m_events")) | (F.col("success") != F.col("m_success")) |
                 (F.col("failed") != F.col("m_failed")) | (F.col("pending") != F.col("m_pending")) |
                 (F.col("revenue") != F.col("m_revenue")) | F.col("events").isNull() | F.col("m_events").isNull()).count()
chk("mart_hourly: jam yang BEDA dengan manifest (dari 168)", mism, 0)
for nm in ["mart_payment", "mart_channel", "mart_region", "mart_category"]:
    d = spark.read.parquet(f"{OUT}/{nm}")
    chk(f"{nm}: SUM(events) = lolos", d.select(F.sum("events")).first()[0], n_good)
    chk(f"{nm}: SUM(revenue) = manifest", d.select(F.sum("revenue")).first()[0], m["revenue_success_clean"])

print("\n[ETL-S] AUDIT KEANDALAN (hard check)")
ok_all = True
for name, got, exp, ok in checks:
    ok_all &= ok
    print(f"  {'OK   ' if ok else 'BEDA '} {name:<58} hasil={got}  harapan={exp}")

print("\n[ETL-S] Jam bertanda anomali (info, bukan syarat lulus):")
for r in r_h.where("is_anomaly").orderBy("event_hour").select(
        F.date_format("event_hour", "yyyy-MM-dd HH:00").alias("jam"), "events", "failure_rate_pct", "avg_latency_ms",
        "ratio_vs_typical", "is_failure_spike", "is_traffic_surge").collect():
    print(f"   {r['jam']}  events={r['events']}  gagal={r['failure_rate_pct']}%  latency={r['avg_latency_ms']}ms  x{r['ratio_vs_typical']} dari biasanya  "
          f"spike_gagal={r['is_failure_spike']} lonjakan={r['is_traffic_surge']}")

print(f"\n[ETL-S] selesai dalam {time.time() - T0:.0f} detik")
print("[ETL-S] HASIL:", "LULUS" if ok_all else "GAGAL")
spark.stop()
sys.exit(0 if ok_all else 1)
