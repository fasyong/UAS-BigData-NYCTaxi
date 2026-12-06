"""Tahap 4 (bonus streaming) - Siapkan event JSON Lines dari data bersih.

Mengambil perjalanan N hari pertama dari /user/hadoop/clean/trips, mengubah tiap
perjalanan menjadi satu event JSON (urut waktu), lalu menyimpannya sebagai satu
file teks di HDFS: /user/hadoop/event_jsonl/

Format event (mengikuti contoh di instruksi UAS, ditambah beberapa kolom):
  {"id_transaksi":"...","waktu":"2025-05-01T08:30:00","kategori":"Manhattan",
   "nilai":25.3,"tip":4.0,"zona":"Midtown Center","bandara":false}

Jalankan (default 2 hari, sekitar 250-300 ribu event; minimal syarat 100.000):
  docker compose exec spark-master /opt/spark/bin/spark-submit \
    --master spark://spark-master:7077 --executor-memory 1g /opt/jobs/04_siapkan_event.py 2
"""
import sys

from pyspark.sql import SparkSession, functions as F

HDFS = "hdfs://namenode:8020/user/hadoop"
HARI = int(sys.argv[1]) if len(sys.argv) > 1 else 2

spark = (SparkSession.builder.appName("UAS-04-SiapkanEvent")
         .config("spark.sql.session.timeZone", "UTC")
         .getOrCreate())

trips = spark.read.parquet(f"{HDFS}/clean/trips")
awal = trips.agg(F.min("tanggal")).first()[0]
print(f"Ambil {HARI} hari mulai {awal}")

event = (trips
         .filter(F.col("tanggal") < F.date_add(F.lit(awal), HARI))
         .filter(F.col("pu_borough").isNotNull())
         .select(
             F.sha2(F.concat_ws("|", "vendorid", "tpep_pickup_datetime", "tpep_dropoff_datetime",
                                "pulocationid", "dolocationid", "total_amount"), 256)
              .substr(1, 16).alias("id_transaksi"),
             F.date_format("tpep_pickup_datetime", "yyyy-MM-dd'T'HH:mm:ss").alias("waktu"),
             F.col("pu_borough").alias("kategori"),
             F.col("total_amount").alias("nilai"),
             F.col("tip_amount").alias("tip"),
             F.col("pu_zone").alias("zona"),
             F.col("ke_dari_bandara").alias("bandara"),
             F.col("tpep_pickup_datetime").alias("_urut")))

n = event.count()
print(f"Jumlah event: {n:,}")
if n < 100_000:
    print("PERINGATAN: kurang dari 100.000 event; tambah jumlah hari (argumen pertama).")

# Satu partisi lalu diurutkan di dalamnya -> file JSONL terurut waktu (penting untuk watermark)
(event.repartition(1).sortWithinPartitions("_urut").drop("_urut")
 .write.mode("overwrite").json(f"{HDFS}/event_jsonl"))

spark.stop()
