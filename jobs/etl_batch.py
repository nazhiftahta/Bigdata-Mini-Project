"""
FASE 2 + FASE 3 (BATCH) - ETL PySpark: RAW (HDFS) -> bersih + agregat (HDFS, Parquet)

Cara jalan (dari master):
  spark-submit /home/praktikan/jobs/etl_batch.py

Alur:
  Extract   : baca Parquet RAW hasil ingestion (/raw/sales)
  Transform : hapus duplikat, rapikan teks, pulihkan kategori, tangani NULL,
              karantina baris tidak valid / pencilan, buat kolom turunan, agregasi
  Load      : tulis Parquet ke HDFS (sales_clean + 4 mart + rejected)
  Audit     : jumlah baris RAW = baris bersih + baris ditolak (tidak ada yang hilang diam-diam)
"""
import json
import sys

from pyspark.sql import SparkSession, Window, functions as F

BASE = "hdfs://master:8020/user/praktikan/miniproject"
RAW_PATH = f"{BASE}/raw/sales"
OUT_BASE = f"{BASE}/output_parquet"
REJECT_PATH = f"{BASE}/rejected"
AUDIT_JSON = "/home/praktikan/data/retail_audit.json"
OUTLIER_RATIO = 10.0   # harga > 10x atau < 1/10 median produk dianggap pencilan

BASE_COLS = ["id", "order_id", "order_date", "customer_id", "product_id", "category",
             "region", "quantity", "unit_price", "discount_pct", "payment_method"]
CANONICAL_CATEGORIES = {"Elektronik", "Fashion", "Makanan Minuman", "Perawatan Pribadi",
                        "Rumah Tangga", "Olahraga", "Buku Alat Tulis", "Mainan"}


def log(msg):
    print(f"[ETL] {msg}", flush=True)


spark = (SparkSession.builder.appName("batch-etl-sales")
         .config("spark.sql.shuffle.partitions", "8")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

# ============================ EXTRACT ============================
raw = spark.read.parquet(RAW_PATH).withColumn("discount_pct", F.col("discount_pct").cast("int"))
n_raw = raw.count()
log(f"EXTRACT  : {n_raw} baris dibaca dari RAW")

# ============================ TRANSFORM ===========================
# 1) Duplikat: order_id adalah kunci bisnis, simpan baris dengan id terkecil
w_dup = Window.partitionBy("order_id").orderBy("id")
ranked = raw.withColumn("_rn", F.row_number().over(w_dup))
dups = (ranked.filter("_rn > 1").drop("_rn")
        .select(*BASE_COLS).withColumn("reject_reason", F.lit("DUPLIKAT")))
df = ranked.filter("_rn = 1").drop("_rn")

# 2) Rapikan teks (spasi, huruf besar/kecil). Hitung dulu berapa nilai yang berubah.
n_messy = df.filter(F.col("category").isNotNull()
                    & (F.col("category") != F.initcap(F.trim(F.col("category"))))).count()
for c in ["order_id", "customer_id", "product_id", "region", "payment_method"]:
    df = df.withColumn(c, F.trim(F.col(c)))
df = df.withColumn("category", F.initcap(F.trim(F.col("category"))))

# 3) Pulihkan kategori NULL dari awalan product_id (join ke tabel rujukan kecil / broadcast)
prefix_map = spark.createDataFrame(
    [("ELK", "Elektronik"), ("FSH", "Fashion"), ("MKN", "Makanan Minuman"),
     ("PRS", "Perawatan Pribadi"), ("RMT", "Rumah Tangga"), ("OLR", "Olahraga"),
     ("BKU", "Buku Alat Tulis"), ("MNN", "Mainan")], ["prefix", "category_ref"])
df = (df.withColumn("prefix", F.substring_index("product_id", "-", 1))
        .join(F.broadcast(prefix_map), "prefix", "left"))
n_cat_recovered = df.filter(F.col("category").isNull() & F.col("category_ref").isNotNull()).count()
n_cat_conflict = df.filter(F.col("category").isNotNull()
                           & (F.col("category") != F.col("category_ref"))).count()
df = df.withColumn("category", F.coalesce(F.col("category"), F.col("category_ref"))) \
       .drop("prefix", "category_ref")

# 4) Region NULL -> 'Tidak Diketahui' (tidak bisa dipulihkan)
n_region_filled = df.filter(F.col("region").isNull()).count()
df = df.withColumn("region", F.coalesce(F.col("region"), F.lit("Tidak Diketahui")))

# 5) Validasi jumlah: NULL / <= 0 tidak bisa dipakai menghitung pendapatan
df = df.withColumn(
    "reject_reason",
    F.when(F.col("quantity").isNull(), F.lit("QTY_NULL"))
     .when(F.col("quantity") <= 0, F.lit("QTY_TIDAK_VALID")))

# 6) Pencilan harga: bandingkan dengan median harga produk itu sendiri
median_per_product = (df.filter(F.col("reject_reason").isNull())
                      .groupBy("product_id")
                      .agg(F.percentile_approx(F.col("unit_price").cast("double"), 0.5)
                           .alias("median_price")))
df = df.join(F.broadcast(median_per_product), "product_id", "left")
price = F.col("unit_price").cast("double")
is_outlier = (price > F.col("median_price") * OUTLIER_RATIO) | (price < F.col("median_price") / OUTLIER_RATIO)
df = df.withColumn(
    "reject_reason",
    F.when(F.col("reject_reason").isNotNull(), F.col("reject_reason"))
     .when(is_outlier, F.lit("HARGA_PENCILAN")))
df = df.persist()

# 7) Pisahkan: bersih vs ditolak (karantina)
invalid = df.filter(F.col("reject_reason").isNotNull()).select(*BASE_COLS, "reject_reason")
rejected = dups.unionByName(invalid).persist()

clean = (df.filter(F.col("reject_reason").isNull()).select(*BASE_COLS)
         .withColumn("gross", (F.col("unit_price") * F.col("quantity")).cast("decimal(18,2)"))
         .withColumn("revenue", (F.col("gross") * (F.lit(100) - F.col("discount_pct")) / F.lit(100))
                     .cast("decimal(18,2)"))
         .withColumn("year", F.year("order_date"))
         .withColumn("month", F.month("order_date"))
         .withColumn("quarter", F.quarter("order_date"))
         .withColumn("year_month", F.date_format("order_date", "yyyy-MM"))
         .withColumn("is_weekend", F.dayofweek("order_date").isin(1, 7))
         .withColumn("revenue_tier",
                     F.when(F.col("revenue") < 100000, F.lit("Kecil"))
                      .when(F.col("revenue") < 1000000, F.lit("Sedang"))
                      .otherwise(F.lit("Besar")))
         .persist())

n_clean = clean.count()
n_rejected = rejected.count()
by_reason = {r["reject_reason"]: r["count"] for r in rejected.groupBy("reject_reason").count().collect()}
log(f"TRANSFORM: bersih={n_clean} ditolak={n_rejected} per alasan={by_reason}")
log(f"           teks dirapikan={n_messy} kategori dipulihkan={n_cat_recovered} "
    f"(konflik={n_cat_conflict}) region diisi={n_region_filled}")

# 8) Agregasi (mart untuk dashboard)
monthly = (clean.groupBy("year_month")
           .agg(F.countDistinct("order_id").alias("orders"),
                F.sum("quantity").alias("units"),
                F.sum("revenue").alias("revenue"))
           .withColumn("avg_order_value", (F.col("revenue") / F.col("orders")).cast("decimal(18,2)"))
           .withColumn("prev_revenue", F.lag(F.col("revenue").cast("double"))
                       .over(Window.orderBy("year_month")))
           .withColumn("mom_growth_pct",
                       F.round((F.col("revenue").cast("double") - F.col("prev_revenue"))
                               / F.col("prev_revenue") * 100, 2))
           .drop("prev_revenue").orderBy("year_month"))

total_revenue = float(clean.agg(F.sum("revenue")).first()[0])
by_category = (clean.groupBy("category")
               .agg(F.sum("revenue").alias("revenue"), F.sum("quantity").alias("units"),
                    F.countDistinct("order_id").alias("orders"))
               .withColumn("share_pct", F.round(F.col("revenue").cast("double") / total_revenue * 100, 2))
               .withColumn("rank", F.dense_rank().over(Window.orderBy(F.col("revenue").desc())))
               .orderBy("rank"))

by_region = (clean.groupBy("region")
             .agg(F.sum("revenue").alias("revenue"), F.countDistinct("order_id").alias("orders"),
                  F.sum("quantity").alias("units"))
             .withColumn("avg_order_value", (F.col("revenue") / F.col("orders")).cast("decimal(18,2)"))
             .withColumn("share_pct", F.round(F.col("revenue").cast("double") / total_revenue * 100, 2))
             .orderBy(F.col("revenue").desc()))

by_product = (clean.groupBy("product_id", "category")
              .agg(F.sum("quantity").alias("units"), F.sum("revenue").alias("revenue"),
                   F.round(F.avg(F.col("unit_price").cast("double")), 2).alias("avg_price"),
                   F.countDistinct("order_id").alias("orders")))

# ============================== LOAD ==============================
# sales_clean: satu berkas per bulan (repartition + partitionBy) agar tidak banyak berkas kecil
clean.repartition("year_month").write.mode("overwrite").partitionBy("year_month") \
     .parquet(f"{OUT_BASE}/sales_clean")
for name, frame in [("mart_monthly", monthly), ("mart_category", by_category),
                    ("mart_region", by_region), ("mart_product", by_product)]:
    frame.coalesce(1).write.mode("overwrite").parquet(f"{OUT_BASE}/{name}")
rejected.coalesce(1).write.mode("overwrite").parquet(REJECT_PATH)
log(f"LOAD     : parquet ditulis ke {OUT_BASE}/ (sales_clean, mart_*) dan {REJECT_PATH}")

# ============================= AUDIT ==============================
checks = []  # (nama, nilai, harapan, ok)


def check(name, actual, expected):
    checks.append((name, actual, expected, actual == expected))


# (a) hukum kekekalan baris + baca balik dari HDFS
back_clean = spark.read.parquet(f"{OUT_BASE}/sales_clean")
back_rej = spark.read.parquet(REJECT_PATH)
check("RAW = bersih + ditolak", n_clean + n_rejected, n_raw)
check("sales_clean di HDFS = bersih", back_clean.count(), n_clean)
check("rejected di HDFS = ditolak", back_rej.count(), n_rejected)

# (b) mutu data pada hasil akhir
q = back_clean.agg(
    F.sum(F.col("category").isNull().cast("int")).alias("null_cat"),
    F.sum(F.col("region").isNull().cast("int")).alias("null_region"),
    F.sum(F.col("revenue").isNull().cast("int")).alias("null_revenue"),
    F.min("quantity").alias("min_qty"),
    F.countDistinct("order_id").alias("uniq_order"),
    F.collect_set("category").alias("categories")).first()
check("NULL category", q["null_cat"], 0)
check("NULL region", q["null_region"], 0)
check("NULL revenue", q["null_revenue"], 0)
check("quantity minimum > 0", q["min_qty"] > 0, True)
check("order_id unik", q["uniq_order"], n_clean)
check("kategori sesuai daftar baku", set(q["categories"]) <= CANONICAL_CATEGORIES, True)
check("konflik kategori vs product_id", n_cat_conflict, 0)

hard_ok = all(c[3] for c in checks)

# (c) pembanding terhadap cacat yang disuntikkan generator (data uji)
soft = []
try:
    with open(AUDIT_JSON, encoding="utf-8") as f:
        inj = json.load(f)["injected"]
    soft = [
        ("DUPLIKAT", by_reason.get("DUPLIKAT", 0), inj["duplicate_rows"]),
        ("QTY_NULL", by_reason.get("QTY_NULL", 0), inj["quantity_null"]),
        ("QTY_TIDAK_VALID", by_reason.get("QTY_TIDAK_VALID", 0), inj["quantity_zero_or_negative"]),
        ("HARGA_PENCILAN", by_reason.get("HARGA_PENCILAN", 0), inj["unit_price_outlier_x100"]),
        ("teks dirapikan", n_messy, inj["category_messy_case_or_spaces"]),
        ("kategori dipulihkan", n_cat_recovered, inj["category_null"]),
        ("region diisi", n_region_filled, inj["region_null"]),
    ]
except (OSError, KeyError, ValueError) as e:
    log(f"(berkas audit generator tidak terbaca: {e}; pembanding dilewati)")

log("---- Audit (wajib lulus) ----")
for name, actual, expected, ok in checks:
    log(f"{name:<34} hasil={actual!s:<10} harapan={expected!s:<10} {'OK' if ok else 'BEDA'}")
if soft:
    log("---- Pembanding dengan cacat yang disuntikkan generator ----")
    for name, actual, expected in soft:
        log(f"{name:<34} terdeteksi={actual!s:<8} disuntikkan={expected!s:<8} "
            f"{'COCOK' if actual == expected else 'BEDA'}")
log("HASIL: LULUS (tidak ada data hilang)" if hard_ok else "HASIL: GAGAL (ada audit yang tidak lulus)")
spark.stop()
sys.exit(0 if hard_ok else 1)