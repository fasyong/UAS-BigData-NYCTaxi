"""Tahap 2 - Analisis bisnis NYC Yellow Taxi dengan Spark DataFrame API dan Spark SQL.

Pertanyaan bisnis:
  Q1. Kapan (jam & hari) permintaan taksi paling tinggi?           -> DataFrame API
  Q2. Zona/borough mana yang paling banyak menghasilkan perjalanan
      dan pendapatan?                                                -> Spark SQL
  Q3. Faktor apa yang berkaitan dengan besar tip penumpang
      (jam, jarak, borough)?                                         -> Spark SQL
  Q4. Seberapa besar kontribusi perjalanan bandara (JFK, LGA, EWR)?  -> DataFrame API
  Q5. (tambahan) Seberapa banyak perjalanan yang terkena biaya
      kemacetan CBD (berlaku sejak Januari 2025)?                    -> Spark SQL

Semua hasil disimpan di HDFS:
  /user/hadoop/output/<nama>      (Parquet, hasil utama)
  /user/hadoop/output_csv/<nama>  (CSV 1 file, untuk visualisasi)

Jalankan:
  docker compose exec spark-master /opt/spark/bin/spark-submit \
    --master spark://spark-master:7077 --executor-memory 1g /opt/jobs/02_analisis.py
"""
from pyspark.sql import SparkSession, functions as F

HDFS = "hdfs://namenode:8020/user/hadoop"

spark = (SparkSession.builder.appName("UAS-02-Analisis")
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.shuffle.partitions", "16")  # klaster kecil, default 200 terlalu banyak
         .getOrCreate())

trips = spark.read.parquet(f"{HDFS}/clean/trips").cache()
trips.createOrReplaceTempView("trips")
print("Jumlah perjalanan bersih:", f"{trips.count():,}")


def simpan(df, nama):
    """Simpan hasil sebagai Parquet (utama) dan CSV satu file (untuk grafik)."""
    df.write.mode("overwrite").parquet(f"{HDFS}/output/{nama}")
    df.coalesce(1).write.mode("overwrite").option("header", True).csv(f"{HDFS}/output_csv/{nama}")
    print(f"\n=== {nama} ===")
    df.show(15, truncate=False)


# ---------------------------------------------------------------------------
# Q1. Pola permintaan per jam dan hari (DataFrame API)
# ---------------------------------------------------------------------------
jumlah_hari = trips.groupBy("hari_ke").agg(F.countDistinct("tanggal").alias("n_tanggal"))
q1 = (trips.groupBy("hari_ke", "hari", "jam")
      .agg(F.count("*").alias("jumlah_perjalanan"),
           F.round(F.avg("total_amount"), 2).alias("rata_tarif"),
           F.round(F.avg("kecepatan_mph"), 2).alias("rata_kecepatan_mph"))
      .join(jumlah_hari, "hari_ke")
      # rata-rata per hari kalender, supaya hari yang muncul 5x dalam sebulan tidak "menang" otomatis
      .withColumn("rata_perjalanan_per_hari", F.round(F.col("jumlah_perjalanan") / F.col("n_tanggal"), 1))
      .orderBy("hari_ke", "jam"))
simpan(q1, "q1_permintaan_jam_hari")

tren_harian = (trips.groupBy("tanggal")
               .agg(F.count("*").alias("jumlah_perjalanan"),
                    F.round(F.sum("total_amount"), 2).alias("pendapatan"))
               .orderBy("tanggal"))
simpan(tren_harian, "q1_tren_harian")

# ---------------------------------------------------------------------------
# Q2. Zona dan borough teratas (Spark SQL)
# ---------------------------------------------------------------------------
q2_zona = spark.sql("""
    SELECT pu_borough AS borough,
           pu_zone    AS zona_jemput,
           COUNT(*)                         AS jumlah_perjalanan,
           ROUND(SUM(total_amount), 2)      AS pendapatan,
           ROUND(AVG(total_amount), 2)      AS rata_tarif,
           ROUND(AVG(trip_distance), 2)     AS rata_jarak_mil
    FROM trips
    WHERE pu_zone IS NOT NULL AND pu_borough NOT IN ('Unknown', 'N/A')
    GROUP BY pu_borough, pu_zone
    ORDER BY pendapatan DESC
    LIMIT 20
""")
simpan(q2_zona, "q2_zona_teratas")

q2_borough = spark.sql("""
    SELECT pu_borough AS borough,
           COUNT(*)                                                    AS jumlah_perjalanan,
           ROUND(100 * COUNT(*) / SUM(COUNT(*)) OVER (), 2)            AS persen_perjalanan,
           ROUND(SUM(total_amount), 2)                                 AS pendapatan,
           ROUND(100 * SUM(total_amount) / SUM(SUM(total_amount)) OVER (), 2) AS persen_pendapatan
    FROM trips
    WHERE pu_borough IS NOT NULL
    GROUP BY pu_borough
    ORDER BY pendapatan DESC
""")
simpan(q2_borough, "q2_borough")

# ---------------------------------------------------------------------------
# Q3. Perilaku tip (Spark SQL). Tip hanya tercatat untuk pembayaran kartu kredit,
#     jadi analisis tip dibatasi pada payment_type = 1.
# ---------------------------------------------------------------------------
q3_bayar = spark.sql("""
    SELECT metode_bayar,
           COUNT(*) AS jumlah_perjalanan,
           ROUND(100 * COUNT(*) / SUM(COUNT(*)) OVER (), 2) AS persen
    FROM trips
    GROUP BY metode_bayar
    ORDER BY jumlah_perjalanan DESC
""")
simpan(q3_bayar, "q3_metode_bayar")

q3_jarak = spark.sql("""
    SELECT CASE WHEN trip_distance < 1  THEN '1. < 1 mil'
                WHEN trip_distance < 3  THEN '2. 1-3 mil'
                WHEN trip_distance < 7  THEN '3. 3-7 mil'
                WHEN trip_distance < 15 THEN '4. 7-15 mil'
                ELSE                         '5. >= 15 mil' END AS kelompok_jarak,
           COUNT(*)                          AS jumlah_perjalanan,
           ROUND(AVG(persen_tip), 2)         AS rata_persen_tip,
           ROUND(PERCENTILE_APPROX(persen_tip, 0.5), 2) AS median_persen_tip,
           ROUND(AVG(tip_amount), 2)         AS rata_tip_usd,
           ROUND(100 * AVG(CASE WHEN tip_amount = 0 THEN 1 ELSE 0 END), 2) AS persen_tanpa_tip
    FROM trips
    WHERE payment_type = 1 AND persen_tip <= 100
    GROUP BY 1
    ORDER BY 1
""")
simpan(q3_jarak, "q3_tip_per_jarak")

q3_jam = spark.sql("""
    SELECT jam,
           ROUND(AVG(persen_tip), 2) AS rata_persen_tip,
           ROUND(AVG(tip_amount), 2) AS rata_tip_usd,
           COUNT(*)                  AS jumlah_perjalanan
    FROM trips
    WHERE payment_type = 1 AND persen_tip <= 100
    GROUP BY jam
    ORDER BY jam
""")
simpan(q3_jam, "q3_tip_per_jam")

q3_borough = spark.sql("""
    SELECT pu_borough AS borough,
           ROUND(AVG(persen_tip), 2) AS rata_persen_tip,
           ROUND(AVG(tip_amount), 2) AS rata_tip_usd,
           COUNT(*)                  AS jumlah_perjalanan
    FROM trips
    WHERE payment_type = 1 AND persen_tip <= 100 AND pu_borough IS NOT NULL
    GROUP BY pu_borough
    HAVING COUNT(*) >= 1000
    ORDER BY rata_persen_tip DESC
""")
simpan(q3_borough, "q3_tip_per_borough")

# ---------------------------------------------------------------------------
# Q4. Perjalanan bandara (DataFrame API)
# ---------------------------------------------------------------------------
nama_bandara = (F.when((F.col("pulocationid") == 132) | (F.col("dolocationid") == 132), "JFK")
                 .when((F.col("pulocationid") == 138) | (F.col("dolocationid") == 138), "LaGuardia")
                 .when((F.col("pulocationid") == 1) | (F.col("dolocationid") == 1), "Newark (EWR)")
                 .otherwise("Non-bandara"))

total = trips.agg(F.count("*").alias("n"), F.sum("total_amount").alias("rp")).first()
q4 = (trips.withColumn("bandara", nama_bandara)
      .groupBy("bandara")
      .agg(F.count("*").alias("jumlah_perjalanan"),
           F.round(F.sum("total_amount"), 2).alias("pendapatan"),
           F.round(F.avg("total_amount"), 2).alias("rata_tarif"),
           F.round(F.avg("trip_distance"), 2).alias("rata_jarak_mil"),
           F.round(F.avg("durasi_menit"), 1).alias("rata_durasi_menit"))
      .withColumn("persen_perjalanan", F.round(100 * F.col("jumlah_perjalanan") / total["n"], 2))
      .withColumn("persen_pendapatan", F.round(100 * F.col("pendapatan") / total["rp"], 2))
      .orderBy(F.desc("pendapatan")))
simpan(q4, "q4_bandara")

q4_jam = (trips.filter("ke_dari_bandara")
          .groupBy("jam")
          .agg(F.count("*").alias("jumlah_perjalanan"),
               F.round(F.avg("durasi_menit"), 1).alias("rata_durasi_menit"),
               F.round(F.avg("total_amount"), 2).alias("rata_tarif"))
          .orderBy("jam"))
simpan(q4_jam, "q4_bandara_per_jam")

# ---------------------------------------------------------------------------
# Q5. Biaya kemacetan CBD (Spark SQL) - kolom hanya terisi untuk data 2025 ke atas
# ---------------------------------------------------------------------------
q5 = spark.sql("""
    SELECT pu_borough AS borough,
           COUNT(*) AS jumlah_perjalanan,
           SUM(CASE WHEN cbd_congestion_fee > 0 THEN 1 ELSE 0 END) AS kena_biaya_cbd,
           ROUND(100 * AVG(CASE WHEN cbd_congestion_fee > 0 THEN 1 ELSE 0 END), 2) AS persen_kena_cbd,
           ROUND(SUM(cbd_congestion_fee), 2) AS total_biaya_cbd
    FROM trips
    WHERE pu_borough IS NOT NULL
    GROUP BY pu_borough
    ORDER BY total_biaya_cbd DESC
""")
simpan(q5, "q5_biaya_cbd")

spark.stop()
