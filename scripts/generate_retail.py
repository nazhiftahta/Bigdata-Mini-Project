#!/usr/bin/env python3
"""
Generator data penjualan retail sintetis untuk Mini Project Modul 15 (skenario batch).

Keluaran:
  /home/praktikan/data/retail_seed.sql    -> dimuat ke MySQL (database retail, tabel sales)
  /home/praktikan/data/retail_audit.json  -> jumlah cacat yang disuntikkan (untuk audit data loss)

Data sengaja dibuat "kotor" agar tahap ETL PySpark punya pekerjaan nyata.
Seed tetap (42), sehingga hasilnya selalu sama.
"""
import json
import random
import sys
from datetime import date, timedelta

SEED = 42
N_BASE = 200_000
OUT_SQL = sys.argv[1] if len(sys.argv) > 1 else "/home/praktikan/data/retail_seed.sql"
OUT_AUDIT = sys.argv[2] if len(sys.argv) > 2 else "/home/praktikan/data/retail_audit.json"

# Jumlah cacat (baris saling lepas, kecuali duplikat)
N_NULL_QTY = 2_000      # quantity NULL
N_NULL_CAT = 3_000      # category NULL (bisa dipulihkan dari product_id)
N_MESSY_CAT = 6_000     # category huruf kecil / spasi berlebih
N_NULL_REGION = 2_000   # region NULL
N_PRICE_OUTLIER = 600   # unit_price x100
N_NEG_QTY = 1_000       # quantity <= 0 (retur / salah input)
N_DUPLICATE = 2_000     # baris kembar (muncul tepat setelah aslinya)

random.seed(SEED)

# kode, nama kategori, bobot, rentang harga dasar (Rupiah)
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
PAYMENTS = [("Transfer", 0.35), ("E-Wallet", 0.35), ("Kartu Kredit", 0.15), ("COD", 0.15)]
MONTH_FACTOR = {1: 0.95, 2: 0.90, 3: 1.00, 4: 1.00, 5: 1.05, 6: 1.00,
                7: 1.05, 8: 1.00, 9: 1.00, 10: 1.10, 11: 1.30, 12: 1.40}

START, END = date(2025, 1, 1), date(2026, 6, 30)

# --- produk: 20 per kategori, harga dasar tetap ---
products = {}  # kode -> list[(product_id, base_price)]
for code, _, _, (lo, hi) in CATEGORIES:
    items = []
    for k in range(1, 21):
        base = round(lo * (hi / lo) ** random.random(), -2)
        items.append((f"{code}-{k:03d}", max(base, 1000.0)))
    products[code] = items

# --- hari dengan bobot (tren naik + musiman + akhir pekan) ---
days, weights = [], []
d, i = START, 0
while d <= END:
    months_elapsed = (d.year - START.year) * 12 + d.month - START.month
    w = (1 + 0.03 * months_elapsed) * MONTH_FACTOR[d.month] * (1.2 if d.weekday() >= 5 else 1.0)
    days.append(d)
    weights.append(w)
    d += timedelta(days=1)

order_dates = sorted(random.choices(days, weights=weights, k=N_BASE))
cat_codes = random.choices(CATEGORIES, weights=[c[2] for c in CATEGORIES], k=N_BASE)
regions = random.choices([r[0] for r in REGIONS], weights=[r[1] for r in REGIONS], k=N_BASE)
payments = random.choices([p[0] for p in PAYMENTS], weights=[p[1] for p in PAYMENTS], k=N_BASE)
qtys = random.choices([1, 2, 3, 4, 5, 6, 8, 10], weights=[45, 25, 12, 8, 5, 2, 2, 1], k=N_BASE)
discs = random.choices([0, 0, 0, 5, 10, 15, 20], k=N_BASE)

rows = []
for n in range(N_BASE):
    code, cat_name, _, _ = cat_codes[n]
    pid, base = random.choice(products[code])
    price = round(base * (1 + random.uniform(-0.05, 0.05)), -2)
    rows.append({
        "order_id": f"INV{n + 1:07d}",
        "order_date": order_dates[n].isoformat(),
        "customer_id": f"C{random.randint(1, 8000):05d}",
        "product_id": pid,
        "category": cat_name,
        "region": regions[n],
        "quantity": qtys[n],
        "unit_price": max(price, 1000.0),
        "discount_pct": discs[n],
        "payment_method": payments[n],
    })

# --- suntik cacat pada himpunan baris yang saling lepas ---
total_defects = N_NULL_QTY + N_NULL_CAT + N_MESSY_CAT + N_NULL_REGION + N_PRICE_OUTLIER + N_NEG_QTY
picked = random.sample(range(N_BASE), total_defects)
pos = 0


def take(k):
    global pos
    s = picked[pos:pos + k]
    pos += k
    return s


for ix in take(N_NULL_QTY):
    rows[ix]["quantity"] = None
for ix in take(N_NULL_CAT):
    rows[ix]["category"] = None
for ix in take(N_MESSY_CAT):
    c = rows[ix]["category"]
    rows[ix]["category"] = random.choice([c.lower(), c.upper(), f"  {c} ", f"{c} "])
for ix in take(N_NULL_REGION):
    rows[ix]["region"] = None
for ix in take(N_PRICE_OUTLIER):
    rows[ix]["unit_price"] = rows[ix]["unit_price"] * 100
for ix in take(N_NEG_QTY):
    rows[ix]["quantity"] = random.choice([0, -1, -2, -3])

# --- duplikat: salinan persis, ditempatkan tepat setelah aslinya ---
dup_idx = set(random.sample(range(N_BASE), N_DUPLICATE))
final_rows = []
for ix, r in enumerate(rows):
    final_rows.append(r)
    if ix in dup_idx:
        final_rows.append(dict(r))


def lit(v):
    if v is None:
        return "NULL"
    if isinstance(v, (int, float)):
        return f"{v:.2f}" if isinstance(v, float) else str(v)
    return "'" + str(v).replace("\\", "\\\\").replace("'", "''") + "'"


COLS = ["order_id", "order_date", "customer_id", "product_id", "category",
        "region", "quantity", "unit_price", "discount_pct", "payment_method"]

SCHEMA = """DROP TABLE IF EXISTS sales;
CREATE TABLE sales (
  id INT AUTO_INCREMENT PRIMARY KEY,
  order_id VARCHAR(12) NOT NULL,
  order_date DATE NOT NULL,
  customer_id VARCHAR(8) NOT NULL,
  product_id VARCHAR(10) NOT NULL,
  category VARCHAR(30) NULL,
  region VARCHAR(30) NULL,
  quantity INT NULL,
  unit_price DECIMAL(12,2) NOT NULL,
  discount_pct TINYINT NOT NULL,
  payment_method VARCHAR(20) NOT NULL,
  KEY idx_order_date (order_date)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
"""

BATCH = 2000
with open(OUT_SQL, "w", encoding="utf-8", newline="\n") as f:
    f.write("SET NAMES utf8mb4;\n")
    f.write(SCHEMA)
    for s in range(0, len(final_rows), BATCH):
        chunk = final_rows[s:s + BATCH]
        f.write(f"INSERT INTO sales ({', '.join(COLS)}) VALUES\n")
        f.write(",\n".join("(" + ", ".join(lit(r[c]) for c in COLS) + ")" for r in chunk))
        f.write(";\n")

audit = {
    "seed": SEED,
    "rows_total_in_mysql": len(final_rows),
    "rows_unique_before_duplicates": N_BASE,
    "injected": {
        "duplicate_rows": N_DUPLICATE,
        "quantity_null": N_NULL_QTY,
        "quantity_zero_or_negative": N_NEG_QTY,
        "category_null": N_NULL_CAT,
        "category_messy_case_or_spaces": N_MESSY_CAT,
        "region_null": N_NULL_REGION,
        "unit_price_outlier_x100": N_PRICE_OUTLIER,
    },
    "date_range": [START.isoformat(), END.isoformat()],
}
with open(OUT_AUDIT, "w", encoding="utf-8", newline="\n") as f:
    json.dump(audit, f, indent=2)

print(json.dumps(audit, indent=2))