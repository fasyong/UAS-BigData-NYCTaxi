# Proyek UAS Analisis Big Data — Pola Perjalanan Taksi Kuning New York

Pipeline big data end-to-end: **Docker Compose → HDFS + YARN (MapReduce) → Apache Spark (DataFrame, SQL, MLlib)**
untuk menganalisis data perjalanan NYC Yellow Taxi, ditambah jalur lanjutan
**Kafka → Spark Structured Streaming → Cassandra** (bonus).

## Pertanyaan bisnis

| No | Pertanyaan | Teknik |
|----|------------|--------|
| Q1 | Kapan (jam & hari) permintaan taksi paling tinggi? | Spark DataFrame |
| Q2 | Zona/borough mana yang menghasilkan perjalanan dan pendapatan terbesar? | **Spark SQL** |
| Q3 | Faktor apa yang berkaitan dengan besar tip (jarak, jam, borough)? | **Spark SQL** |
| Q4 | Seberapa besar kontribusi perjalanan bandara (JFK, LaGuardia, Newark)? | Spark DataFrame |
| Q5 | Berapa porsi perjalanan yang terkena biaya kemacetan CBD (berlaku 2025)? | **Spark SQL** |
| ML | Dapatkah tarif diprediksi dari jarak, durasi, waktu, dan lokasi? | Spark MLlib (nilai tambah) |
| S  | Berapa jumlah perjalanan dan pendapatan tiap borough per menit, secara real-time? | Kafka + Structured Streaming + Cassandra (bonus) |

## Data

| Item | Keterangan |
|------|------------|
| Sumber | NYC Taxi & Limousine Commission — TLC Trip Record Data, https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page |
| Lisensi | NYC Terms of Use, http://www1.nyc.gov/home/terms-of-use.page |
| File utama | `yellow_tripdata_2025-05.parquet` (default; bisa ditambah bulan lain) — jutaan baris per bulan, 20 kolom |
| File pelengkap | `taxi_zone_lookup.csv` — nama borough & zona untuk 265 LocationID (digabung/join) |
| Data pribadi | Tidak ada; TLC tidak mengumpulkan identitas penumpang |
| Tanggal unduh | Tercatat otomatis di `data/SUMBER_DATA.txt` |

Kamus data resmi: https://www.nyc.gov/assets/tlc/downloads/pdf/data_dictionary_trip_records_yellow.pdf

## Struktur folder

```
UAS-BigData-NYCTaxi/
├── docker-compose.yml        # 6 service wajib + kafka & cassandra (profile "streaming")
├── config                    # konfigurasi Hadoop (variabel lingkungan)
├── run_all.sh                # jalur wajib sekali jalan (langkah 0-8), log ke logs/run_all.log
├── run_streaming.sh          # jalur bonus sekali jalan, log ke logs/run_streaming.log
├── jalankan_semua.bat        # Windows: klik dua kali -> run_all.sh lewat Git Bash
├── jalankan_streaming.bat    # Windows: klik dua kali -> run_streaming.sh
├── jalankan_semua.command    # macOS: klik dua kali di Finder -> run_all.sh
├── jalankan_streaming.command# macOS: klik dua kali di Finder -> run_streaming.sh
├── data/
│   ├── trips/                # Parquet mentah TLC (TIDAK di-commit, unduh ulang)
│   ├── event/                # potongan event untuk Kafka (TIDAK di-commit, dibuat ulang)
│   ├── hasil/                # hasil analisis CSV dari HDFS (di-commit, hasil run asli)
│   └── SUMBER_DATA.txt       # tanggal & sumber unduhan
├── jobs/
│   ├── 01_cleaning.py        # pembersihan + join zona -> /clean/trips (Parquet)
│   ├── 02_analisis.py        # Q1–Q5 -> /output (Parquet) + /output_csv (CSV)
│   ├── 03_mllib_prediksi_tarif.py   # nilai tambah: regresi tarif
│   ├── 04_siapkan_event.py   # bonus: ubah data bersih jadi event JSON Lines
│   └── streaming.py          # bonus: Kafka -> agregasi per menit -> Cassandra
├── mapreduce/
│   ├── run_mapreduce.sh      # pi test + wordcount zona + Hadoop Streaming (opsional)
│   ├── mapper_jam.py
│   └── reducer_jam.py
├── streaming/
│   ├── siapkan_streaming.sh  # buat topic Kafka + keyspace/tabel Cassandra
│   ├── jalankan_streaming.sh # spark-submit job streaming
│   ├── kirim_event.sh        # kirim event ke Kafka bertahap
│   ├── init.cql              # skema Cassandra
│   └── contoh_kueri.cql      # kueri demo
├── scripts/
│   ├── download_data.py      # unduh data TLC
│   ├── load_to_hdfs.sh       # salin data ke HDFS
│   ├── export_hasil.sh       # ambil hasil CSV dari HDFS ke data/hasil/
│   └── visualisasi.py        # buat grafik PNG ke grafik/
├── grafik/                   # 10 grafik PNG hasil run asli (dipakai di laporan)
├── logs/                     # log run asli (run_all, run_streaming, streaming_job)
└── laporan/
    └── Laporan_UAS_ABD_NYC_Taxi.docx
```

Hasil di `data/hasil/`, `grafik/`, dan `logs/` berasal dari run sungguhan dengan data Mei 2025
(4.591.845 baris mentah → 4.047.966 baris bersih), jadi bisa diperiksa tanpa menjalankan ulang klaster.

## Prasyarat

- Docker Desktop (Windows/macOS) atau Docker Engine + Compose plugin (Linux).
  Alokasikan RAM Docker minimal 6 GB (8 GB lebih nyaman): *Settings → Resources → Memory*.
- Python 3 di laptop (untuk unduh data dan grafik). Di macOS perintahnya `python3` dan `pip3`.
- **Windows:** jalankan skrip `.sh` dengan **Git Bash** atau **WSL**, atau klik dua kali file `.bat`.
- **macOS:** jalankan skrip `.sh` langsung di **Terminal**, atau klik dua kali file `.command` di Finder.

### Catatan khusus macOS

- **Apple Silicon (M1/M2/M3/M4):** image resmi `apache/hadoop` hanya tersedia untuk amd64, jadi
  `docker-compose.yml` memasang `platform: linux/amd64` pada keempat service Hadoop. Pastikan
  *Settings → General → "Use Rosetta for x86_64/amd64 emulation on Apple Silicon"* aktif di Docker Desktop.
  Spark, Kafka, dan Cassandra berjalan native arm64. Mac Intel tidak perlu pengaturan apa pun.
- **Klik dua kali `.command` diblokir** ("cannot be opened because it is from an unidentified developer"):
  klik kanan → *Open* sekali, atau jalankan dari Terminal: `bash run_all.sh`.
  Jika muncul "Permission denied": `chmod +x *.command *.sh`.
- Folder proyek sebaiknya di dalam folder home (mis. `~/Documents/...`) supaya bisa di-mount Docker Desktop.

## Cara cepat (sekali jalan)

```bash
# Jalur wajib: unduh data, nyalakan klaster, HDFS, cleaning, MapReduce, Q1–Q5, MLlib, ekspor hasil
bash run_all.sh            # atau mulai dari langkah tertentu: bash run_all.sh 4
# Jalur bonus Kafka + Cassandra (setelah run_all.sh selesai)
bash run_streaming.sh
# Grafik
pip3 install pandas matplotlib && python3 scripts/visualisasi.py
```

Windows: klik dua kali `jalankan_semua.bat` lalu `jalankan_streaming.bat`.
macOS: klik dua kali `jalankan_semua.command` lalu `jalankan_streaming.command`.
Status akhir tertulis di log: `STATUS: SELESAI SEMUA` dan `STATUS: SELESAI STREAMING`.

Langkah manual di bawah ini sama isinya, berguna untuk demo atau bila ada langkah yang gagal.

## Cara menjalankan

```bash
# 1. Unduh data (sekali saja)
python3 scripts/download_data.py             # default bulan 2025-05 (Windows: python)
# python3 scripts/download_data.py 2025-05 2025-06   # bila ingin lebih dari satu bulan

# 2. Nyalakan klaster
docker compose up -d
docker compose ps                            # keenam container harus "running"
#   HDFS UI : http://localhost:9870  (Live Nodes = 1)
#   YARN UI : http://localhost:8088
#   Spark UI: http://localhost:8080

# 3. Muat data ke HDFS
bash scripts/load_to_hdfs.sh

# 4. Pembersihan data dengan Spark
docker compose exec spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 --executor-memory 1g /opt/jobs/01_cleaning.py

# 5. Job MapReduce di YARN (butuh output langkah 4)
bash mapreduce/run_mapreduce.sh

# 6. Analisis bisnis Q1–Q5
docker compose exec spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 --executor-memory 1g /opt/jobs/02_analisis.py

# 7. (Nilai tambah) MLlib — pasang numpy sekali, lalu jalankan
docker compose exec -u root spark-master pip install numpy
docker compose exec -u root spark-worker pip install numpy
docker compose exec spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 --executor-memory 1g /opt/jobs/03_mllib_prediksi_tarif.py

# 8. Ambil hasil & buat grafik
bash scripts/export_hasil.sh
pip3 install pandas matplotlib               # Windows: pip
python3 scripts/visualisasi.py               # Windows: python                # grafik PNG di folder grafik/
```

> `docker compose down` menghapus isi HDFS. Data asli tetap aman di `data/`; ulangi langkah 3 dan seterusnya setelah klaster dibuat ulang.

## Jalur lanjutan (bonus): Kafka + Spark Structured Streaming + Cassandra

Alur: perjalanan taksi bersih diubah menjadi event JSON (urut waktu) → dikirim bertahap ke topic Kafka
`transaksi` → Spark Structured Streaming menghitung **jumlah perjalanan, pendapatan, tip, dan perjalanan
bandara per borough per jendela 1 menit** (watermark 2 menit) → hasil disimpan ke Cassandra
`uas.ringkasan_per_menit`.

Format event:
```json
{"id_transaksi":"f81d072309e84e07","waktu":"2025-05-01T00:02:26","kategori":"Manhattan","nilai":14.78,"tip":2.78,"zona":"Midtown Center","bandara":false}
```

Desain tabel Cassandra mengikuti pola kueri dashboard *"tampilkan menit-menit terbaru untuk borough X"*:
partition key `kategori` (borough), clustering key `waktu_mulai` urut menurun. Baris dengan kunci sama
ditimpa (upsert), jadi pembaruan ringkasan dari Spark tidak menimbulkan duplikat.

Langkah (setelah jalur wajib sampai langkah 4 selesai):

```bash
# a. Hemat RAM: matikan YARN sementara, lalu nyalakan Kafka + Cassandra
docker compose stop resourcemanager nodemanager
docker compose --profile streaming up -d

# b. Buat topic Kafka dan tabel Cassandra (menunggu Cassandra siap otomatis)
bash streaming/siapkan_streaming.sh

# c. Siapkan event dari data bersih (2 hari pertama, >100.000 event)
docker compose exec spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 --executor-memory 1g /opt/jobs/04_siapkan_event.py 2

# d. Terminal 1: jalankan job streaming (biarkan terbuka, hentikan dengan Ctrl+C)
bash streaming/jalankan_streaming.sh

# e. Terminal 2: kirim event bertahap (10.000 event per bagian, jeda 5 detik)
bash streaming/kirim_event.sh 10000 5

# f. Lihat hasil di Cassandra
docker compose exec -T cassandra cqlsh -f /opt/streaming/contoh_kueri.cql
```

Catatan:
- Waktu event adalah waktu lokal New York yang disimpan apa adanya (zona sesi Spark = UTC), jadi di cqlsh
  tampil sebagai `+0000` tetapi angkanya sama dengan jam di data asli.
- Untuk mengulang dari awal: hapus checkpoint
  `docker compose exec namenode hdfs dfs -rm -r -f /user/hadoop/checkpoint/streaming`
  dan kosongkan tabel `docker compose exec -T cassandra cqlsh -e "TRUNCATE uas.ringkasan_per_menit;"`.
- Total RAM jalur streaming cukup besar; laptop 8 GB sebaiknya mematikan YARN seperti langkah (a).

## Lokasi hasil di HDFS

| Path | Isi |
|------|-----|
| `/user/hadoop/raw/` | data mentah (Parquet + CSV zona) |
| `/user/hadoop/clean/trips` | data bersih, Parquet dipartisi per `tanggal` |
| `/user/hadoop/output/` | hasil analisis Q1–Q5, laporan cleaning, evaluasi ML (Parquet) |
| `/user/hadoop/output_csv/` | salinan CSV kecil untuk visualisasi |
| `/user/hadoop/output_mr/` | hasil MapReduce (wordcount zona, streaming per jam) |
| `/user/hadoop/model/gbt_tarif` | model GBT tersimpan |
| `/user/hadoop/event_jsonl` | event JSON Lines untuk Kafka (bonus) |
| `/user/hadoop/checkpoint/streaming` | checkpoint Structured Streaming (bonus) |

## Aturan pembersihan data (01_cleaning.py)

Jumlah baris tiap langkah disimpan di `output/laporan_cleaning` untuk tabel di laporan.

1. Hapus baris duplikat.
2. Hapus baris dengan nilai kosong pada kolom kunci (waktu, lokasi, jarak, tarif).
3. Buang perjalanan dengan tanggal di luar bulan file (data TLC memuat sebagian kecil tanggal salah).
4. Buang nilai tidak wajar: jarak ≤ 0 atau > 100 mil, durasi < 1 menit atau > 3 jam, tarif ≤ 0 atau > 500 USD, total ≤ 0, tip negatif, LocationID di luar 1–263.
5. Buang kecepatan rata-rata > 80 mph.
6. `passenger_count` kosong/0 diisi 1; tipe kolom disamakan antarbulan.
7. Tambah kolom turunan: tanggal, jam, hari, durasi, kecepatan, metode bayar, persen tip (kartu kredit saja), penanda bandara, nama borough/zona (join dengan Taxi Zone Lookup).

## Kendala umum

| Gejala | Solusi |
|--------|--------|
| Container berhenti sendiri / laptop sangat lambat | Naikkan memori Docker Desktop (≥ 6 GB). Saat hanya menjalankan Spark: `docker compose stop resourcemanager nodemanager` |
| Live Nodes = 0 | `docker compose logs datanode`; pastikan semua service memakai file `config` yang sama |
| `Permission denied` saat Spark menulis | Pastikan `HADOOP_USER_NAME: hadoop` ada di service Spark |
| `Connection refused` ke namenode:8020 | Tunggu beberapa detik setelah `docker compose up` |
| `port is already allocated` | Ubah port kiri, mis. `"19870:9870"` |
| `ModuleNotFoundError: numpy` di job MLlib | Jalankan dua perintah `pip install numpy` pada langkah 7 |
| Spark gagal mengunduh paket `--packages` | Pastikan ada internet; opsi `--conf spark.jars.ivy=/tmp/.ivy2` sudah dipasang di skrip |
| Job streaming tidak mendapat resource | Jangan jalankan job batch bersamaan; skrip sudah membatasi `--total-executor-cores 1` |
| `cqlsh` gagal terhubung | Cassandra belum siap; tunggu `nodetool status` menampilkan `UN` |
| Ringkasan di Cassandra kosong padahal event terkirim | Checkpoint lama sudah melewati offset; hapus checkpoint (lihat bagian bonus) lalu kirim ulang |
| macOS: `exec format error` / container Hadoop crash di Apple Silicon | Aktifkan Rosetta di Docker Desktop (lihat Catatan khusus macOS); jangan hapus `platform: linux/amd64` |
| macOS: port 7000/5000 bentrok AirPlay | Proyek ini tidak memakai port itu; bila mengubah port, matikan *AirPlay Receiver* di System Settings |
| `$'\r': command not found` | Skrip tersimpan dengan akhiran CRLF; repo memakai `.gitattributes` agar `.sh` selalu LF — clone ulang atau `sed -i '' $'s/\r$//' *.sh` (macOS) |
| Hadoop Streaming (Python) dilewati | Image `apache/hadoop` tidak berisi `python3`; wordcount bawaan Hadoop sudah memenuhi syarat MapReduce |
| Unduhan data gagal 403 | Coba lagi beberapa menit kemudian atau unduh manual dari halaman TLC ke `data/trips/` |

## Referensi kode

Konfigurasi `docker-compose.yml`, `config`, dan pola perintah `spark-submit` diadaptasi dari dokumen instruksi UAS Analisis Big Data dan dokumentasi resmi Apache Hadoop/Spark.
