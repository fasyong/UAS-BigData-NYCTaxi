"""Tahap 3 (nilai tambah) - Prediksi tarif dengan Spark MLlib.

Model regresi memprediksi fare_amount dari jarak, durasi, jam, hari, borough,
dan status bandara. Dibandingkan dua model: Linear Regression (baseline) dan
GBT Regressor. Memakai sampel 20% agar ringan di laptop.

Catatan: PySpark MLlib butuh numpy. Image spark:3.5.9-python3 belum menyertakannya,
jadi pasang sekali sebelum menjalankan job ini (lihat README):
  docker compose exec -u root spark-master pip install numpy
  docker compose exec -u root spark-worker pip install numpy

Jalankan:
  docker compose exec spark-master /opt/spark/bin/spark-submit \
    --master spark://spark-master:7077 --executor-memory 1g /opt/jobs/03_mllib_prediksi_tarif.py
"""
from pyspark.sql import SparkSession, functions as F
from pyspark.ml import Pipeline
from pyspark.ml.feature import StringIndexer, OneHotEncoder, VectorAssembler
from pyspark.ml.regression import LinearRegression, GBTRegressor
from pyspark.ml.evaluation import RegressionEvaluator

HDFS = "hdfs://namenode:8020/user/hadoop"
spark = (SparkSession.builder.appName("UAS-03-MLlib")
         .config("spark.sql.shuffle.partitions", "16")
         .getOrCreate())

data = (spark.read.parquet(f"{HDFS}/clean/trips")
        .filter(F.col("pu_borough").isNotNull())
        .select("fare_amount", "trip_distance", "durasi_menit", "jam", "hari_ke",
                F.col("akhir_pekan").cast("int").alias("akhir_pekan"),
                F.col("ke_dari_bandara").cast("int").alias("bandara"),
                "pu_borough", "do_borough", "ratecodeid")
        .na.fill({"ratecodeid": 1, "do_borough": "Unknown"})
        .sample(fraction=0.2, seed=42))

latih, uji = data.randomSplit([0.8, 0.2], seed=42)
latih.cache()
print(f"Data latih: {latih.count():,} | data uji: {uji.count():,}")

kategori = ["pu_borough", "do_borough"]
indexer = StringIndexer(inputCols=kategori, outputCols=[c + "_idx" for c in kategori],
                        handleInvalid="keep")
onehot = OneHotEncoder(inputCols=[c + "_idx" for c in kategori],
                       outputCols=[c + "_ohe" for c in kategori])
fitur = VectorAssembler(
    inputCols=["trip_distance", "durasi_menit", "jam", "hari_ke", "akhir_pekan",
               "bandara", "ratecodeid"] + [c + "_ohe" for c in kategori],
    outputCol="fitur")

model_model = {
    "LinearRegression": LinearRegression(featuresCol="fitur", labelCol="fare_amount"),
    "GBTRegressor": GBTRegressor(featuresCol="fitur", labelCol="fare_amount",
                                 maxIter=30, maxDepth=5, seed=42),
}

hasil = []
for nama, reg in model_model.items():
    pipe = Pipeline(stages=[indexer, onehot, fitur, reg]).fit(latih)
    pred = pipe.transform(uji)
    metrik = {m: RegressionEvaluator(labelCol="fare_amount", predictionCol="prediction",
                                     metricName=m).evaluate(pred)
              for m in ["rmse", "mae", "r2"]}
    print(nama, metrik)
    hasil.append((nama, round(metrik["rmse"], 3), round(metrik["mae"], 3), round(metrik["r2"], 4)))
    if nama == "GBTRegressor":
        pipe.write().overwrite().save(f"{HDFS}/model/gbt_tarif")
        (pred.select("fare_amount", F.round("prediction", 2).alias("prediksi"),
                     "trip_distance", "durasi_menit", "pu_borough")
         .sample(fraction=0.01, seed=1)
         .write.mode("overwrite").parquet(f"{HDFS}/output/ml_contoh_prediksi"))

evaluasi = spark.createDataFrame(hasil, ["model", "rmse", "mae", "r2"])
evaluasi.show()
evaluasi.write.mode("overwrite").parquet(f"{HDFS}/output/ml_evaluasi")
evaluasi.coalesce(1).write.mode("overwrite").option("header", True) \
        .csv(f"{HDFS}/output_csv/ml_evaluasi")

spark.stop()
