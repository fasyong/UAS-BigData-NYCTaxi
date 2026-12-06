"""Tahap 1 - Pembersihan data NYC Yellow Taxi.

Membaca Parquet mentah + Taxi Zone Lookup dari HDFS, membersihkan data
(nilai kosong, duplikat, tipe data, data tidak wajar), menambah kolom turunan,
lalu menyimpan:
  /user/hadoop/clean/trips            -> data bersih (Parquet, dipartisi per tanggal)
  /user/hadoop/output/laporan_cleaning -> jumlah baris tiap langkah (Parquet + CSV)
  /user/hadoop/mr_input/...           -> input teks untuk job MapReduce

Jalankan:
  docker compose exec spark-master /opt/spark/bin/spark-submit \
    --master spark://spark-master:7077 --executor-memory 1g /opt/jobs/01_cleaning.py
"""
from pyspark import StorageLevel
from pyspark.sql import SparkSession, functions as F, types as T

HDFS = "hdfs://namenode:8020/user/hadoop"

spark = (SparkSession.builder.appName("UAS-01-Cleaning")
         .config("spark.sql.session.timeZone", "UTC")  # timestamp TLC = waktu lokal NYC, jangan digeser
         .config("spark.sql.shuffle.partitions", "16")  # klaster kecil, default 200 terlalu banyak
         .getOrCreate())
sc = spark.sparkContext

# ---------------------------------------------------------------------------
# 1. Baca data mentah per file lalu satukan.
#    File TLC tiap bulan kadang beda tipe kolom (int32 vs int64, double vs long)
#    dan beda huruf besar-kecil (Airport_fee vs airport_fee), jadi tiap file
#    dibaca terpisah, nama kolom dikecilkan, tipe disamakan, lalu di-union.
# ---------------------------------------------------------------------------
TIPE = {
    "vendorid": T.IntegerType(),
    "tpep_pickup_datetime": T.TimestampType(),
    "tpep_dropoff_datetime": T.TimestampType(),
    "passenger_count": T.IntegerType(),
    "trip_distance": T.DoubleType(),
    "ratecodeid": T.IntegerType(),
    "store_and_fwd_flag": T.StringType(),
    "pulocationid": T.IntegerType(),
    "dolocationid": T.IntegerType(),
    "payment_type": T.IntegerType(),
    "fare_amount": T.DoubleType(),
    "extra": T.DoubleType(),
    "mta_tax": T.DoubleType(),
    "tip_amount": T.DoubleType(),
    "tolls_amount": T.DoubleType(),
    "improvement_surcharge": T.DoubleType(),
    "total_amount": T.DoubleType(),
    "congestion_surcharge": T.DoubleType(),
    "airport_fee": T.DoubleType(),
    "cbd_congestion_fee": T.DoubleType(),   # baru ada sejak data 2025
}

jvm = sc._jvm
fs = jvm.org.apache.hadoop.fs.FileSystem.get(
    jvm.java.net.URI(HDFS), sc._jsc.hadoopConfiguration())
files = [str(s.getPath()) for s in fs.listStatus(jvm.org.apache.hadoop.fs.Path(f"{HDFS}/raw/trips"))
         if str(s.getPath()).endswith(".parquet")]
print("File mentah:", files)


def baca_satu(path):
    d = spark.read.parquet(path)
    d = d.toDF(*[c.lower() for c in d.columns])
    kolom = []
    for nama, tipe in TIPE.items():
        if nama in d.columns:
            kolom.append(F.col(nama).cast(tipe).alias(nama))
        else:
            kolom.append(F.lit(None).cast(tipe).alias(nama))
    return d.select(*kolom).withColumn("sumber_file", F.lit(path.split("/")[-1]))


mentah = None
for p in sorted(files):
    d = baca_satu(p)
    mentah = d if mentah is None else mentah.unionByName(d)

mentah.printSchema()
langkah = []  # (urutan, langkah, jumlah_baris)


def catat(no, nama, df):
    n = df.count()
    langkah.append((no, nama, n))
    print(f"[{no}] {nama}: {n:,} baris")
    return n


catat(0, "data mentah", mentah)

# Bulan yang diharapkan dari nama file (yellow_tripdata_2025-05.parquet -> 2025-05),
# dipakai untuk membuang record dengan tanggal salah (misal tahun 2008 atau 2026).
bulan_file = F.regexp_extract("sumber_file", r"(\d{4}-\d{2})", 1)

# ---------------------------------------------------------------------------
# 2. Pembersihan
# ---------------------------------------------------------------------------
d1 = mentah.dropDuplicates(list(TIPE)).persist(StorageLevel.MEMORY_AND_DISK)
catat(1, "hapus duplikat", d1)

d2 = d1.dropna(subset=["tpep_pickup_datetime", "tpep_dropoff_datetime",
                       "pulocationid", "dolocationid", "trip_distance",
                       "fare_amount", "total_amount"])
catat(2, "hapus nilai kosong di kolom kunci", d2)

d3 = (d2
      .withColumn("durasi_menit",
                  (F.unix_timestamp("tpep_dropoff_datetime") -
                   F.unix_timestamp("tpep_pickup_datetime")) / 60.0)
      .filter(F.date_format("tpep_pickup_datetime", "yyyy-MM") == bulan_file))
catat(3, "buang tanggal di luar bulan file", d3)

d4 = d3.filter(
    (F.col("trip_distance") > 0) & (F.col("trip_distance") <= 100) &
    (F.col("durasi_menit") >= 1) & (F.col("durasi_menit") <= 180) &
    (F.col("fare_amount") > 0) & (F.col("fare_amount") <= 500) &
    (F.col("total_amount") > 0) & (F.col("tip_amount") >= 0) &
    (F.col("pulocationid").between(1, 263)) & (F.col("dolocationid").between(1, 263))
)
catat(4, "buang nilai tidak wajar (jarak, durasi, tarif, zona)", d4)

d5 = d4.withColumn("kecepatan_mph", F.col("trip_distance") / (F.col("durasi_menit") / 60.0)) \
       .filter(F.col("kecepatan_mph") <= 80)
catat(5, "buang kecepatan > 80 mph (tidak masuk akal di kota)", d5)

# passenger_count kosong/0 cukup sering; diisi 1 (nilai paling umum) alih-alih dibuang
d6 = d5.withColumn("passenger_count",
                   F.when((F.col("passenger_count").isNull()) | (F.col("passenger_count") == 0), 1)
                    .otherwise(F.col("passenger_count")))

# ---------------------------------------------------------------------------
# 3. Kolom turunan + join dengan zona (gabungan dua sumber data)
# ---------------------------------------------------------------------------
zona = (spark.read.option("header", True).csv(f"{HDFS}/raw/zones/taxi_zone_lookup.csv")
        .select(F.col("LocationID").cast("int").alias("id"),
                F.col("Borough").alias("borough"),
                F.col("Zone").alias("zone")))
pu = zona.select(F.col("id").alias("pulocationid"),
                 F.col("borough").alias("pu_borough"), F.col("zone").alias("pu_zone"))
do = zona.select(F.col("id").alias("dolocationid"),
                 F.col("borough").alias("do_borough"), F.col("zone").alias("do_zone"))

BANDARA = [1, 132, 138]  # 1 = Newark (EWR), 132 = JFK, 138 = LaGuardia

bersih = (d6
          .withColumn("tanggal", F.to_date("tpep_pickup_datetime"))
          .withColumn("jam", F.hour("tpep_pickup_datetime"))
          .withColumn("hari", F.date_format("tpep_pickup_datetime", "E"))      # Mon, Tue, ...
          .withColumn("hari_ke", F.dayofweek("tpep_pickup_datetime"))          # 1=Minggu
          .withColumn("akhir_pekan", F.col("hari_ke").isin(1, 7))
          .withColumn("metode_bayar",
                      F.when(F.col("payment_type") == 1, "Kartu kredit")
                       .when(F.col("payment_type") == 2, "Tunai")
                       .when(F.col("payment_type") == 3, "Tanpa biaya")
                       .when(F.col("payment_type") == 4, "Sengketa")
                       .when(F.col("payment_type") == 0, "Flex fare")
                       .otherwise("Lainnya"))
          .withColumn("persen_tip",
                      F.when(F.col("payment_type") == 1,
                             F.round(F.col("tip_amount") / F.col("fare_amount") * 100, 2)))
          .withColumn("ke_dari_bandara",
                      F.col("pulocationid").isin(BANDARA) | F.col("dolocationid").isin(BANDARA))
          .join(F.broadcast(pu), "pulocationid", "left")
          .join(F.broadcast(do), "dolocationid", "left"))

catat(6, "data bersih akhir", bersih)

# ---------------------------------------------------------------------------
# 4. Simpan hasil
# ---------------------------------------------------------------------------
(bersih.repartition("tanggal")
 .write.mode("overwrite").partitionBy("tanggal")
 .parquet(f"{HDFS}/clean/trips"))

laporan = spark.createDataFrame(langkah, ["urutan", "langkah", "jumlah_baris"]).orderBy("urutan")
laporan.show(truncate=False)
laporan.write.mode("overwrite").parquet(f"{HDFS}/output/laporan_cleaning")
laporan.coalesce(1).write.mode("overwrite").option("header", True) \
       .csv(f"{HDFS}/output_csv/laporan_cleaning")

# Input untuk MapReduce (teks biasa agar bisa dibaca Hadoop):
#  a) pickup_zone : satu baris = nama zona jemput (spasi diganti _) -> untuk wordcount bawaan
#  b) jam_tarif   : "<jam>\t<total_amount>"                      -> untuk Hadoop Streaming (opsional)
(bersih.select(F.regexp_replace(F.coalesce("pu_zone", F.lit("Unknown")), r"[\s/]+", "_").alias("value"))
 .write.mode("overwrite").text(f"{HDFS}/mr_input/pickup_zone"))
(bersih.select(F.concat_ws("\t", F.col("jam").cast("string"),
                           F.col("total_amount").cast("string")).alias("value"))
 .write.mode("overwrite").text(f"{HDFS}/mr_input/jam_tarif"))

d1.unpersist()
spark.stop()
