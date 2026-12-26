"""
FASE 1 (BATCH) - Data Ingestion: MySQL (retail.sales) -> HDFS (raw, Parquet)

Cara jalan (dari master):
  spark-submit --jars /home/praktikan/jars/mysql-connector-j-8.0.33.jar \
      /home/praktikan/jobs/batch_ingest.py

Isi:
  1. Ambil "sidik jari" tabel sumber di MySQL (jumlah baris, SUM id, SUM harga, rentang tanggal, jumlah NULL).
  2. Baca tabel sales lewat JDBC, dibagi per rentang id (paralel).
  3. Tulis apa adanya ke HDFS sebagai Parquet (lapisan RAW, tanpa pembersihan).
  4. Baca balik dari HDFS dan cocokkan sidik jarinya dengan MySQL (bukti tidak ada data hilang).
"""
import sys

from pyspark.sql import SparkSession, functions as F

JDBC_URL = "jdbc:mysql://mysql:3306/retail?useSSL=false&allowPublicKeyRetrieval=true&serverTimezone=UTC"
JDBC_PROPS = {"user": "praktikan", "password": "praktikan", "driver": "com.mysql.cj.jdbc.Driver"}
RAW_PATH = "hdfs://master:8020/user/praktikan/miniproject/raw/sales"
NUM_PARTITIONS = 4


def log(msg):
    print(f"[INGEST] {msg}", flush=True)


spark = SparkSession.builder.appName("batch-ingest-mysql-to-hdfs").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

# 1. Sidik jari sumber (dihitung oleh MySQL sendiri)
FINGERPRINT_SQL = """
SELECT COUNT(*)                  AS n,
       MIN(id)                   AS min_id,
       MAX(id)                   AS max_id,
       SUM(id)                   AS sum_id,
       SUM(unit_price)           AS sum_price,
       MIN(order_date)           AS d_min,
       MAX(order_date)           AS d_max,
       SUM(quantity IS NULL)     AS null_qty,
       SUM(category IS NULL)     AS null_cat,
       SUM(region IS NULL)       AS null_region
FROM sales
"""
src = (spark.read.format("jdbc")
       .option("url", JDBC_URL).option("query", FINGERPRINT_SQL)
       .options(**JDBC_PROPS).load().collect()[0])
log(f"MySQL  : n={src['n']} id={src['min_id']}..{src['max_id']} tanggal={src['d_min']}..{src['d_max']}")

# 2. Baca paralel per rentang id
df = (spark.read.format("jdbc")
      .option("url", JDBC_URL).option("dbtable", "sales")
      .option("partitionColumn", "id")
      .option("lowerBound", int(src["min_id"]))
      .option("upperBound", int(src["max_id"]) + 1)
      .option("numPartitions", NUM_PARTITIONS)
      .option("fetchsize", 10000)
      .options(**JDBC_PROPS).load())
log(f"Membaca sales lewat JDBC dalam {df.rdd.getNumPartitions()} partisi (per rentang id)")

# 3. Tulis apa adanya (RAW) ke HDFS. overwrite -> aman dijalankan ulang.
df.write.mode("overwrite").parquet(RAW_PATH)
log(f"Selesai menulis ke {RAW_PATH}")

# 4. Baca balik dari HDFS dan cocokkan
raw = spark.read.parquet(RAW_PATH)
dst = raw.agg(
    F.count(F.lit(1)).alias("n"),
    F.min("id").alias("min_id"),
    F.max("id").alias("max_id"),
    F.sum("id").alias("sum_id"),
    F.sum("unit_price").alias("sum_price"),
    F.min("order_date").alias("d_min"),
    F.max("order_date").alias("d_max"),
    F.sum(F.col("quantity").isNull().cast("int")).alias("null_qty"),
    F.sum(F.col("category").isNull().cast("int")).alias("null_cat"),
    F.sum(F.col("region").isNull().cast("int")).alias("null_region"),
).collect()[0]
log(f"HDFS   : n={dst['n']} id={dst['min_id']}..{dst['max_id']} tanggal={dst['d_min']}..{dst['d_max']}")

all_ok = True
log("---- Rekonsiliasi MySQL vs HDFS ----")
for key in ["n", "min_id", "max_id", "sum_id", "sum_price", "d_min", "d_max",
            "null_qty", "null_cat", "null_region"]:
    ok = src[key] == dst[key]
    all_ok = all_ok and ok
    log(f"{key:<12} mysql={src[key]!s:<16} hdfs={dst[key]!s:<16} {'OK' if ok else 'BEDA'}")

log("HASIL: LULUS (tidak ada data hilang)" if all_ok else "HASIL: GAGAL (ada ketidaksesuaian)")
spark.stop()
sys.exit(0 if all_ok else 1)