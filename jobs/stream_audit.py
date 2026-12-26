#!/usr/bin/env python3
"""
Audit rekonsiliasi skenario streaming: membandingkan isi HDFS dengan manifest generator.
Hukum kekekalan: RAW = PARSED + REJECTED + DUPLIKAT_DIBUANG
Jalankan: spark-submit /home/praktikan/jobs/stream_audit.py
"""
import argparse
import json
import sys

from pyspark.sql import SparkSession, functions as F

ap = argparse.ArgumentParser()
ap.add_argument("--base", default="hdfs://master:8020/user/praktikan/miniproject")
ap.add_argument("--manifest", default="/home/praktikan/data/stream_manifest.json")
ap.add_argument("--skip-offsets", action="store_true", help="khusus uji tanpa Kafka")
ap.add_argument("--master", default=None)
a = ap.parse_args()

b = SparkSession.builder.appName("stream_audit").config("spark.sql.session.timeZone", "UTC")
if a.master:
    b = b.master(a.master)
spark = b.getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
m = json.load(open(a.manifest, encoding="utf-8"))

raw = spark.read.parquet(f"{a.base}/stream/raw")
parsed = spark.read.parquet(f"{a.base}/stream/parsed")
rej = spark.read.parquet(f"{a.base}/stream/rejected")

n_raw, n_parsed, n_rej = raw.count(), parsed.count(), rej.count()
dup_removed = n_raw - n_parsed - n_rej
checks = []


def chk(name, got, exp):
    checks.append((name, got, exp, got == exp))


chk("raw = pesan terkirim (manifest.lines_sent)", n_raw, m["lines_sent"])
chk("raw: pasangan (partition,offset) unik", raw.select("partition", "offset").distinct().count(), n_raw)
if not a.skip_offsets:
    per = raw.groupBy("partition").agg(F.count("*").alias("n"), F.min("offset").alias("mn"), F.max("offset").alias("mx")).orderBy("partition").collect()
    print("\n[AUDIT] raw per partisi Kafka (bandingkan dengan GetOffsetShell):")
    for r in per:
        print(f"         partisi {r['partition']}: {r['n']} baris, offset {r['mn']}..{r['mx']}")
    chk("raw: offset tiap partisi mulai 0", all(r["mn"] == 0 for r in per), True)
    chk("raw: offset tiap partisi berurutan tanpa celah", all(r["n"] == r["mx"] + 1 for r in per), True)
chk("rejected = baris rusak (manifest.malformed)", n_rej, m["malformed"])
chk("parsed = event unik (manifest.unique_events)", n_parsed, m["unique_events"])
chk("parsed: event_id unik", parsed.select("event_id").distinct().count(), n_parsed)
chk("duplikat dibuang = manifest.duplicates", dup_removed, m["duplicates"])
chk("KEKEKALAN raw = parsed + rejected + duplikat", n_raw, n_parsed + n_rej + dup_removed)
chk("parsed: SUM(angka event_id) = manifest", parsed.select(F.sum(F.substring("event_id", 5, 8).cast("long"))).first()[0], m["sum_numeric_id_unique"])
mm = parsed.select(F.date_format(F.min("event_time"), "yyyy-MM-dd HH:mm:ss"), F.date_format(F.max("event_time"), "yyyy-MM-dd HH:mm:ss")).first()
chk("parsed: waktu event paling awal", mm[0], m["min_event_time"])
chk("parsed: waktu event paling akhir", mm[1], m["max_event_time"])
chk("parsed: amount NULL", parsed.where(F.col("amount").isNull()).count(), m["amount_null"])
chk("parsed: amount <= 0", parsed.where(F.col("amount") <= 0).count(), m["amount_bad"])
chk("parsed: region NULL", parsed.where(F.col("region").isNull()).count(), m["region_null"])
chk("parsed: baris lolos aturan bisnis (amount > 0)", parsed.where(F.col("amount") > 0).count(), m["clean_expected"])
chk("parsed: omzet SUCCESS (amount>0)", parsed.where((F.col("amount") > 0) & (F.col("status") == "SUCCESS")).select(F.sum("amount")).first()[0], m["revenue_success_clean"])
rr = {r["reason"]: r["count"] for r in rej.groupBy("reason").count().collect()}

print("\n[AUDIT] rejected per alasan:", rr)
print("\n[AUDIT] REKONSILIASI STREAMING  (OK = sama dengan manifest generator)")
ok_all = True
for name, got, exp, ok in checks:
    ok_all &= ok
    print(f"  {'OK   ' if ok else 'BEDA '} {name:<55} hasil={got}  harapan={exp}")
print("\n[AUDIT] HASIL:", "LULUS" if ok_all else "GAGAL")
spark.stop()
sys.exit(0 if ok_all else 1)
