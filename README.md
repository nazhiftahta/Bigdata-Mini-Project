# Mini Project Modul 15 — Batch Data Ingestion & Streaming Data

Mini project mata kuliah **CDK3DAB3 Infrastruktur dan Teknologi Big Data** (Telkom University).
Dua pipeline data end-to-end di atas **cluster Hadoop 3 node (1 Master + 2 Slave)** yang berjalan di Docker:

| | Batch | Streaming |
|---|---|---|
| Kasus | Analisis penjualan retail | Monitoring transaksi per jam |
| Sumber | MySQL, 202.000 baris | Generator → Kafka topic `transactions`, 24.340 pesan |
| Ingestion | PySpark JDBC (4 partisi) | Spark Structured Streaming dari Kafka |
| ETL | PySpark: dedup, normalisasi, karantina, agregasi | PySpark: dedup, normalisasi, karantina, deteksi anomali |
| Penyimpanan | HDFS, Parquet | HDFS, Parquet |
| Dashboard | Jupyter (pandas, matplotlib, seaborn) | Jupyter (pandas, matplotlib, seaborn) |

Prinsip utama proyek ini adalah **tidak ada data yang hilang diam-diam**. Setiap tahap punya audit yang mencocokkan jumlah data dengan sumbernya.

## Daftar isi

- [Arsitektur](#arsitektur)
- [Teknologi](#teknologi)
- [Struktur folder](#struktur-folder)
- [Prasyarat](#prasyarat)
- [Menjalankan cluster](#menjalankan-cluster)
- [Pipeline batch](#pipeline-batch)
- [Pipeline streaming](#pipeline-streaming)
- [Hasil terverifikasi](#hasil-terverifikasi)
- [Keandalan: bagaimana data tidak hilang](#keandalan-bagaimana-data-tidak-hilang)
- [Aturan operasional](#aturan-operasional)
- [Keterbatasan](#keterbatasan)
- [Tim](#tim)

## Arsitektur

```mermaid
flowchart LR
  subgraph B[Batch]
    direction LR
    M[(MySQL<br/>retail.sales)] -->|PySpark JDBC| BR[HDFS RAW<br/>Parquet]
    BR -->|ETL PySpark| BO[HDFS output_parquet<br/>+ rejected]
  end
  subgraph S[Streaming]
    direction LR
    G[Generator<br/>Python] -->|producer acks=all| K[[Kafka<br/>topic transactions]]
    K -->|Structured Streaming| SR[HDFS stream<br/>raw / parsed / rejected]
    SR -->|ETL PySpark| SO[HDFS stream_output<br/>+ stream_etl_rejected]
  end
  BO --> D[Dashboard Jupyter]
  SO --> D
```

Semua komponen berjalan sebagai container di jaringan Docker `hadoop-net`:

- `master` : NameNode, ResourceManager, Spark client, Jupyter
- `slave1`, `slave2` : DataNode, NodeManager
- `mysql` : sumber data batch (profil Compose `batch`)
- `kafka` : ZooKeeper + Kafka dalam satu container (profil Compose `streaming`)

MySQL dan Kafka sengaja **tidak dijalankan bersamaan** karena memori Docker terbatas.

## Teknologi

| Komponen | Versi |
|---|---|
| Hadoop (HDFS + YARN) | 3.2.1 |
| Spark (PySpark, Structured Streaming) | 3.5.1, mode `yarn` |
| Kafka (berbasis ZooKeeper) | 3.4.0 (Scala 2.12) |
| Java | 8 |
| OS image | Ubuntu 22.04 |
| Dashboard | Jupyter, pandas, matplotlib, seaborn |

## Struktur folder

```text
bigdata-miniproject/
├── docker-compose.yml            # cluster: master, slave1, slave2, mysql
├── docker-compose.override.yml   # layanan kafka (dibaca otomatis oleh compose)
├── docker/
│   └── kafka/Dockerfile          # image bigdata-kafka:1.0 (FROM bigdata-node:1.1)
├── jobs/                         # kode PySpark dan generator
│   ├── batch_ingest.py           # MySQL -> HDFS RAW
│   ├── etl_batch.py              # RAW -> bersih + mart + rejected
│   ├── stream_generator.py       # generator transaksi (seed 42)
│   ├── stream_ingest.py          # Kafka -> HDFS (3 query streaming)
│   ├── stream_audit.py           # rekonsiliasi 17 pemeriksaan
│   └── etl_stream.py             # parsed -> bersih + 5 mart + karantina
├── scripts/
│   ├── generate_retail.py        # data retail sintetis (seed 42)
│   ├── kafka_entrypoint.sh       # ZooKeeper + Kafka
│   └── kill_streaming.sh         # simulasi job mati mendadak
├── notebooks/
│   ├── dashboard_batch.ipynb
│   └── dashboard_stream.ipynb
├── jars/                         # JAR konektor (tidak di-commit, lihat bagian Prasyarat)
├── charts_batch/  charts_stream/ # grafik hasil dashboard (PNG)
├── data/  logs/                  # artefak lokal (tidak di-commit)
└── README.md
```

> Folder `data/` dan `logs/` berisi hasil run lokal dan tidak masuk repositori.

## Prasyarat

- Windows + Docker Desktop (di-uji dengan RAM 8 GB, `.wslconfig` `memory=4GB`, total memori Docker sekitar 3,8 GiB).
- Image dasar `bigdata-node:1.1` sudah terbangun. Build pertama sangat lama (sekitar 55 menit, lapisan pip paling lama), jadi jangan dibangun ulang tanpa alasan.
- Tutup aplikasi berat (browser, Notion, Spotify) sebelum menjalankan job besar.

**File yang tidak ada di repositori** (terlalu besar atau bisa diunduh), taruh di lokasi berikut:

| File | Lokasi | Catatan |
|---|---|---|
| `kafka_2.12-3.4.0.tgz` (106.441.367 B) | `docker/kafka/` | unduh dari arsip Apache Kafka, verifikasi SHA-512 |
| `mysql-connector-j-8.0.33.jar` | `jars/` | konektor JDBC MySQL |
| `spark-sql-kafka-0-10_2.12-3.5.1.jar` (432.340 B) | `jars/` | konektor Spark–Kafka |
| `spark-token-provider-kafka-0-10_2.12-3.5.1.jar` (56.810 B) | `jars/` | |
| `kafka-clients-3.4.1.jar` (5.050.443 B) | `jars/` | |
| `commons-pool2-2.11.1.jar` (145.516 B) | `jars/` | |

Build image Kafka (sekali saja):

```powershell
docker compose --profile streaming build kafka
```

## Menjalankan cluster

Contoh perintah memakai PowerShell dari folder proyek.

```powershell
# Pilih satu profil per sesi (jangan keduanya)
docker compose --profile streaming up -d      # untuk streaming
# docker compose --profile batch up -d        # untuk batch

# Tunggu sekitar 40 detik, lalu cek kesehatan cluster
docker exec master hdfs dfsadmin -report | Select-String "Live datanodes"   # harus 2
docker exec master yarn node -list                                          # 2 node RUNNING
```

UI web (hanya bisa diakses dari laptop sendiri, port diikat ke `127.0.0.1`):
HDFS NameNode `http://localhost:9870`, YARN `http://localhost:8088`, Jupyter `http://localhost:8888`.

Mematikan cluster:

```powershell
docker compose --profile streaming down       # atau --profile batch
```

## Pipeline batch

Jalankan dengan profil `batch` (MySQL aktif). Basis data `retail`, pengguna `praktikan`.

> Kredensial `praktikan` / `praktikan` hanya untuk lab lokal di dalam jaringan Docker. Jangan dipakai di sistem sungguhan.

<!-- TODO (Nazhif): tambahkan di sini perintah persis yang kalian pakai untuk
     (1) membuat data retail_seed.sql dan memuatnya ke MySQL,
     jika berbeda dari urutan generate_retail.py -> retail_seed.sql -> mysql. -->

```powershell
# 1. Ingestion: MySQL -> HDFS RAW (Parquet), dibaca paralel 4 partisi pada kolom id
docker exec master spark-submit --jars /home/praktikan/jars/mysql-connector-j-8.0.33.jar /home/praktikan/jobs/batch_ingest.py

# 2. ETL: RAW -> output_parquet (+ rejected) dan audit jumlah baris
docker exec master spark-submit /home/praktikan/jobs/etl_batch.py
```

Output di HDFS (`/user/praktikan/miniproject/`):

| Path | Isi |
|---|---|
| `raw/sales` | salinan apa adanya dari MySQL |
| `output_parquet/sales_clean` | data bersih, dipartisi per `year_month` |
| `output_parquet/mart_{monthly,category,region,product}` | tabel agregat untuk dashboard |
| `rejected` | baris yang dikarantina, lengkap dengan alasannya |

Setelah itu buka `notebooks/dashboard_batch.ipynb` di Jupyter dan jalankan semua sel. Grafik tersimpan di `charts_batch/`.

## Pipeline streaming

Jalankan dengan profil `streaming` (Kafka aktif). Jalur data: generator Python → `kafka-console-producer` → topic `transactions` (2 partisi, replication factor 1) → Spark Structured Streaming → HDFS.

**1. Buat topic (sekali saja; topic tidak dibuat otomatis):**

```powershell
docker exec kafka kafka-topics.sh --create --bootstrap-server kafka:9092 --replication-factor 1 --partitions 2 --topic transactions
```

**2. Jalankan job streaming (Terminal 1).** Tunggu sampai tampil "3 query aktif" (sekitar 40 detik):

```powershell
docker exec master spark-submit --jars /home/praktikan/jars/spark-sql-kafka-0-10_2.12-3.5.1.jar,/home/praktikan/jars/spark-token-provider-kafka-0-10_2.12-3.5.1.jar,/home/praktikan/jars/kafka-clients-3.4.1.jar,/home/praktikan/jars/commons-pool2-2.11.1.jar /home/praktikan/jobs/stream_ingest.py --mode live --idle-exit 60
```

`--idle-exit N` membuat job berhenti sendiri setelah N detik tanpa data baru.

**3. Kirim data (Terminal 2).** Generator memakai seed 42 sehingga hasilnya selalu sama:

```powershell
docker exec kafka bash -c "python3 /home/praktikan/jobs/stream_generator.py | kafka-console-producer.sh --bootstrap-server kafka:9092 --topic transactions --producer-property acks=all --producer-property enable.idempotence=true"
```

Opsi `--rate 500` mempercepat pengiriman (dipakai saat demo). Generator juga menulis `data/stream_manifest.json` berisi angka yang diharapkan (jumlah unik, duplikat, rusak, omzet, tabel 168 jam) sebagai acuan audit.

**4. Audit ingestion** (17 pemeriksaan, exit code 1 bila ada yang gagal):

```powershell
docker exec master spark-submit /home/praktikan/jobs/stream_audit.py
```

**5. ETL streaming** (26 pemeriksaan keras, termasuk pencocokan 168 jam dengan manifest):

```powershell
docker exec master spark-submit /home/praktikan/jobs/etl_stream.py
```

**6. Dashboard:** jalankan `notebooks/dashboard_stream.ipynb`. Tujuh grafik tersimpan di `charts_stream/`.

Output di HDFS: `stream/{raw,parsed,rejected}`, checkpoint di `_chk/stream_*`, hasil ETL di `stream_output/{events_clean,mart_hourly,mart_payment,mart_channel,mart_region,mart_category}` dan `stream_etl_rejected`.

**Reset penuh sebelum mengulang dari nol:**

```powershell
docker exec kafka kafka-topics.sh --delete --bootstrap-server kafka:9092 --topic transactions
Start-Sleep 5
docker exec kafka kafka-topics.sh --create --bootstrap-server kafka:9092 --replication-factor 1 --partitions 2 --topic transactions
docker exec master hdfs dfs -rm -r -f /user/praktikan/miniproject/stream /user/praktikan/miniproject/_chk
```

**Uji ketahanan (job mati mendadak):** saat job berjalan, jalankan `bash /home/praktikan/scripts/kill_streaming.sh` di container `master`, lalu jalankan job yang sama lagi. Job melanjutkan dari checkpoint dan audit akhir tetap lulus 17/17.

## Hasil terverifikasi

Semua angka berasal dari log run nyata di laptop kelompok.

**Batch**

| Ukuran | Nilai |
|---|---|
| Baris sumber | 202.000 |
| Baris bersih | 196.400 |
| Baris ditolak | 5.600 (duplikat 2.000, qty NULL 2.000, qty tidak valid 1.000, harga pencilan 600) |
| Sidik jari sumber vs HDFS RAW | 10/10 cocok |
| Waktu ingestion / ETL | 1 m 21 s / 2 m 09 s |
| Omzet total | Rp149.459.133.840 |

**Streaming**

| Ukuran | Nilai |
|---|---|
| Pesan terkirim ke Kafka | 24.340 (offset partisi 12.212 + 12.128) |
| JSON rusak (ke `rejected`) | 100 |
| Duplikat dibuang | 240 |
| Event unik (`parsed`) | 24.000 |
| Event bersih setelah ETL | 23.900 (karantina bisnis 100) |
| Omzet transaksi sukses | Rp14.477.208.800 |
| Pemeriksaan | audit 17/17, ETL 26/26 |
| Anomali terdeteksi | 4 Des 2026 pukul 20.00 dan 21.00 (flash sale: volume sekitar 2,2×, gagal 15,4% vs 4,2%, latensi 613 vs 210 ms) |

Hukum kekekalan yang diperiksa audit: `RAW = PARSED + REJECTED + DUPLIKAT_DIBUANG` (24.340 = 24.000 + 100 + 240).

## Keandalan: bagaimana data tidak hilang

- **Producer**: `acks=all` dan `enable.idempotence=true`, topic tidak dibuat otomatis.
- **Sumber Kafka**: `failOnDataLoss=true`; job gagal keras bila offset yang dibutuhkan sudah hilang.
- **Exactly-once ke HDFS**: sink Parquet dengan checkpoint (`_chk/stream_*`) dan `_spark_metadata`.
- **Pemulihan**: setelah job dimatikan paksa, restart melanjutkan dari checkpoint. Hasil akhir identik dengan run bersih (audit 17/17).
- **Deduplikasi**: `dropDuplicates(["event_id","event_time"])` dengan watermark 1 hari. Watermark pendek pernah membuat sekitar 10 ribu event terbuang diam-diam pada uji lokal, dan audit menangkapnya, sehingga nilai dinaikkan.
- **Baris rusak tidak dibuang**: JSON rusak masuk `rejected` (PERMISSIVE + `_corrupt_record`), baris tidak valid secara bisnis masuk karantina dengan alasan (`AMOUNT_NULL`, `AMOUNT_TIDAK_VALID`, `QTY_TIDAK_VALID`, dan seterusnya).
- **Audit otomatis** di setiap tahap, dibandingkan dengan angka yang dicatat generator.

## Aturan operasional

- Jangan memakai `docker compose stop` / `start` (file PID basi membuat daemon gagal naik). Pakai `down` lalu `up`.
- Jangan memakai `docker compose down -v`: perintah itu **menghapus data HDFS dan Kafka**.
- Jangan membangun ulang image `bigdata-node:1.1`.
- Jangan menjalankan profil `batch` dan `streaming` sekaligus.

## Keterbatasan

- Cluster 3 node berjalan di satu laptop, sehingga ini bukan uji performa cluster fisik.
- Kafka satu broker (replication factor 1), tanpa toleransi kegagalan broker.
- Mode "generator dan job streaming berjalan bersamaan" belum pernah dijalankan utuh; yang terbukti lulus adalah generator selesai dulu, baru job membaca topic.
- Pada run pertama producer sempat menampilkan peringatan `NETWORK_EXCEPTION`; ditangani retry dan hasil akhir tetap tepat 24.340, tetapi akar masalahnya belum diketahui.
- Dashboard berupa gambar statis, bukan dashboard interaktif.

## Tim (Kelompok 8)

| No. | Nama Lengkap | NIM | Peran Utama |
| :---: | --- | --- | --- |
| 1 | Nazhif Tahta ‘Aunillah | 103052400079 | Koordinator, Arsitektur Klaster & Keandalan Streaming |
| 2 | Azka Syamil Deswandi | 103052400040 | Data Engineer & Pipeline Batch |
| 3 | Juandika Akmal Farros | 103052400021 | Infrastruktur Streaming & Producer |
| 4 | Muhammad Nurchasan Ibrahimovic | 103052400089 | Streaming ETL & Audit Kualitas Data |
| 5 | Ghazy Abdad Taqiyuddin | 103052430006 | Visualisasi, Dashboard & Dokumentasi |

Mata kuliah: CDK3DAB3 Infrastruktur dan Teknologi Big Data, Telkom University.
