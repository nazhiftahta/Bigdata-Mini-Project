#!/usr/bin/env python3
"""
Generator transaksi streaming untuk Mini Project Modul 15 (Skenario Streaming, Opsi C:
monitoring transaksi/traffic per jam).

Mencetak SATU event JSON per baris ke STDOUT; di-pipe ke kafka-console-producer:
  python3 stream_generator.py | kafka-console-producer.sh --bootstrap-server kafka:9092 --topic transactions ...

Waktu event adalah waktu SIMULASI (default 7 hari: 2026-12-01 s.d. 2026-12-07), dikirim
dipercepat (default 250 pesan/detik) agar pola per jam terlihat dalam ~2 menit demo.
Seed tetap (42) -> hasil selalu sama.

Cacat yang sengaja disuntikkan (untuk bukti 'tidak ada data hilang'):
  - duplikat      : event yang sama dikirim ulang (mirip retry producer)
  - malformed     : baris bukan JSON valid (terpotong / teks sampah)
  - amount NULL   : amount = null
  - amount <= 0   : amount nol / negatif
  - region NULL   : region = null (dipulihkan menjadi 'Tidak Diketahui')
  - kategori kotor: huruf kecil / spasi berlebih
  - event datang tidak berurutan (jitter sampai 3 menit)
Anomali bisnis: 'flash sale' hari ke-4 jam 20-21 -> volume x3, gagal x4, latency x2.5.

Ringkasan jumlah yang DIKIRIM ditulis ke manifest JSON saat selesai (untuk rekonsiliasi).
"""
import argparse
import json
import math
import random
import sys
import time
from collections import defaultdict
from datetime import datetime, timedelta

CATEGORIES = [
    ("ELK", "Elektronik", 0.15, (150_000, 8_000_000)),
    ("FSH", "Fashion", 0.22, (50_000, 800_000)),
    ("MKN", "Makanan Minuman", 0.25, (5_000, 150_000)),
    ("PRS", "Perawatan Pribadi", 0.12, (15_000, 300_000)),
    ("RMT", "Rumah Tangga", 0.10, (30_000, 1_500_000)),
    ("OLR", "Olahraga", 0.05, (50_000, 2_000_000)),
    ("BKU", "Buku Alat Tulis", 0.06, (10_000, 200_000)),
    ("MNN", "Mainan", 0.05, (25_000, 600_000)),
]
REGIONS = [
    ("Jawa Barat", 0.24), ("DKI Jakarta", 0.20), ("Jawa Timur", 0.17),
    ("Jawa Tengah", 0.12), ("Sumatera Utara", 0.09), ("Sulawesi Selatan", 0.06),
    ("Bali", 0.06), ("Kalimantan Timur", 0.06),
]
PAYMENTS = [("Transfer", 0.30), ("E-Wallet", 0.40), ("Kartu Kredit", 0.15), ("COD", 0.15)]
CHANNELS = [("Mobile App", 0.50), ("Web", 0.35), ("Toko Fisik", 0.15)]

# bobot volume per jam dalam sehari (0..23): sepi dini hari, puncak siang & malam
HOUR_W = [0.25, 0.15, 0.10, 0.08, 0.10, 0.20, 0.45, 0.80, 1.10, 1.30, 1.50, 1.80,
          1.90, 1.60, 1.30, 1.30, 1.40, 1.60, 1.80, 2.10, 2.20, 1.80, 1.00, 0.55]
BASE_FAIL = 0.04
P_PENDING = 0.02


def pick(rng, pairs):
    return rng.choices([p[0] for p in pairs], weights=[p[-1] if len(p) == 2 else p[2] for p in pairs])[0]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--start", default="2026-12-01")
    ap.add_argument("--days", type=int, default=7)
    ap.add_argument("--events", type=int, default=24000, help="jumlah event unik (di luar duplikat & malformed)")
    ap.add_argument("--rate", type=float, default=250.0, help="pesan/detik (0 = tanpa jeda)")
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--manifest", default="/home/praktikan/data/stream_manifest.json")
    ap.add_argument("--n-dup", type=int, default=240)
    ap.add_argument("--n-malformed", type=int, default=100)
    ap.add_argument("--n-amount-null", type=int, default=60)
    ap.add_argument("--n-amount-bad", type=int, default=40)
    ap.add_argument("--n-region-null", type=int, default=80)
    ap.add_argument("--n-cat-messy", type=int, default=300)
    a = ap.parse_args()

    rng = random.Random(a.seed)
    t0 = datetime.strptime(a.start, "%Y-%m-%d")
    n_hours = a.days * 24
    spike_day = min(3, a.days - 1)          # hari ke-4 (indeks 3)
    spike_hours = {spike_day * 24 + 20, spike_day * 24 + 21}

    # --- katalog produk: 20 per kategori, harga tetap ---
    price = {}
    for code, _, _, (lo, hi) in CATEGORIES:
        for k in range(1, 21):
            price[f"{code}-{k:03d}"] = max(round(lo * (hi / lo) ** rng.random(), -2), 1000)
    cat_name = {c[0]: c[1] for c in CATEGORIES}

    # --- jumlah event per jam ---
    hw = []
    for h in range(n_hours):
        dt = t0 + timedelta(hours=h)
        w = HOUR_W[dt.hour] * (1.2 if dt.weekday() >= 5 else 1.0) * (3.0 if h in spike_hours else 1.0)
        hw.append(w)
    tot = sum(hw)
    per_hour = [int(a.events * w / tot) for w in hw]
    rest = a.events - sum(per_hour)
    for h in sorted(range(n_hours), key=lambda i: -(a.events * hw[i] / tot - per_hour[i]))[:rest]:
        per_hour[h] += 1

    # --- bangun event unik, urut waktu ---
    events = []
    for h in range(n_hours):
        secs = sorted(rng.randrange(3600) for _ in range(per_hour[h]))
        for s in secs:
            events.append(t0 + timedelta(hours=h, seconds=s))
    events_meta = []
    for i, ts in enumerate(events, start=1):
        h = int((ts - t0).total_seconds() // 3600)
        spike = h in spike_hours
        code = rng.choices([c[0] for c in CATEGORIES], weights=[c[2] for c in CATEGORIES])[0]
        pid = f"{code}-{rng.randint(1, 20):03d}"
        qty = rng.choices([1, 2, 3, 4, 5], weights=[55, 25, 10, 6, 4])[0]
        r = rng.random()
        pf = BASE_FAIL * (4 if spike else 1)
        status = "FAILED" if r < pf else ("PENDING" if r < pf + P_PENDING else "SUCCESS")
        lat = rng.lognormvariate(math.log(180), 0.45)
        if status == "FAILED":
            lat *= 2.5
        if spike:
            lat *= 2.5
        events_meta.append({
            "event_id": f"TXN-{i:08d}",
            "event_time": ts.strftime("%Y-%m-%d %H:%M:%S"),
            "customer_id": f"C{rng.randint(1, 5000):05d}",
            "product_id": pid,
            "category": cat_name[code],
            "region": pick(rng, REGIONS),
            "qty": qty,
            "amount": int(price[pid] * qty),
            "payment_method": pick(rng, PAYMENTS),
            "channel": pick(rng, CHANNELS),
            "status": status,
            "latency_ms": int(lat),
        })
    n = len(events_meta)

    # --- suntik cacat (indeks saling lepas) ---
    pool = list(range(n))
    rng.shuffle(pool)
    take = lambda k: [pool.pop() for _ in range(k)]
    idx_amount_null = set(take(a.n_amount_null))
    idx_amount_bad = set(take(a.n_amount_bad))
    idx_region_null = set(take(a.n_region_null))
    idx_cat_messy = set(take(a.n_cat_messy))
    for i in idx_amount_null:
        events_meta[i]["amount"] = None
    for i in idx_amount_bad:
        events_meta[i]["amount"] = rng.choice([0, -events_meta[i]["amount"]])
    for i in idx_region_null:
        events_meta[i]["region"] = None
    for i in idx_cat_messy:
        c = events_meta[i]["category"]
        events_meta[i]["category"] = rng.choice([c.lower(), c.upper(), f"  {c}  ", f" {c.lower()}"])

    # --- urutan kedatangan: waktu event + jitter 0-180 detik (tidak berurutan) ---
    order = sorted(range(n), key=lambda i: events[i].timestamp() + rng.uniform(0, 180))
    lines = [json.dumps(events_meta[i], ensure_ascii=False, separators=(",", ":")) for i in order]

    # --- duplikat (kirim ulang beberapa baris kemudian) & malformed ---
    dup_src = rng.sample(range(len(lines)), a.n_dup)
    extra = defaultdict(list)                 # posisi kedatangan -> baris tambahan setelahnya
    for p in dup_src:
        extra[min(p + rng.randint(1, 40), len(lines) - 1)].append(lines[p])
    bad_pos = rng.sample(range(len(lines)), a.n_malformed)
    for j, p in enumerate(bad_pos):
        base = lines[rng.randrange(len(lines))]
        bad = base[: rng.randint(15, max(16, len(base) - 10))] if j % 2 == 0 else \
            rng.choice(["ERROR: gateway timeout", "### CORRUPT RECORD ###", "null-sensor-reading 0x7F", "<html>502 Bad Gateway</html>"])
        extra[p].append(bad)

    # --- manifest harapan (dihitung dari data yang DIBANGUN, bukan dari yang terkirim) ---
    hourly = defaultdict(lambda: {"events": 0, "failed": 0, "pending": 0, "success": 0, "revenue": 0})
    n_clean = 0
    sum_ids_all = 0
    status_counts = defaultdict(int)
    for m in events_meta:
        sum_ids_all += int(m["event_id"][4:])
        status_counts[m["status"]] += 1
        amt = m["amount"]
        if amt is None or amt <= 0:
            continue
        n_clean += 1
        hk = m["event_time"][:13] + ":00:00"
        hh = hourly[hk]
        hh["events"] += 1
        hh[m["status"].lower()] += 1
        if m["status"] == "SUCCESS":
            hh["revenue"] += amt

    # --- kirim ---
    sent = 0
    start = time.time()
    out = sys.stdout
    batch = max(1, int(a.rate // 20)) if a.rate > 0 else 0   # ~20 kali per detik

    def emit(line):
        nonlocal sent
        out.write(line + "\n")
        sent += 1
        if batch and sent % batch == 0:
            out.flush()
            ahead = sent / a.rate - (time.time() - start)
            if ahead > 0:
                time.sleep(ahead)
        if sent % 5000 == 0:
            sys.stderr.write(f"[generator] terkirim {sent} baris\n")
            sys.stderr.flush()

    for pos, line in enumerate(lines):
        emit(line)
        for x in extra.get(pos, []):
            emit(x)
    out.flush()

    manifest = {
        "seed": a.seed, "start": a.start, "days": a.days,
        "lines_sent": sent,
        "unique_events": n,
        "duplicates": a.n_dup,
        "malformed": a.n_malformed,
        "parsed_expected": sent - a.n_malformed,
        "unique_parsed_expected": n,
        "clean_expected": n_clean,
        "amount_null": a.n_amount_null, "amount_bad": a.n_amount_bad,
        "region_null": a.n_region_null, "category_messy": a.n_cat_messy,
        "sum_numeric_id_unique": sum_ids_all,
        "status_counts": dict(status_counts),
        "min_event_time": events[0].strftime("%Y-%m-%d %H:%M:%S"),
        "max_event_time": events[-1].strftime("%Y-%m-%d %H:%M:%S"),
        "revenue_success_clean": sum(h["revenue"] for h in hourly.values()),
        "hourly": [dict(hour=k, **v) for k, v in sorted(hourly.items())],
    }
    with open(a.manifest, "w", encoding="utf-8") as f:
        json.dump(manifest, f, ensure_ascii=False, indent=1)
    sys.stderr.write(f"[generator] SELESAI: {sent} baris terkirim dalam {time.time() - start:.1f} detik; manifest -> {a.manifest}\n")


if __name__ == "__main__":
    main()
