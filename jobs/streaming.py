"""Jalur lanjutan (bonus) - Spark Structured Streaming: Kafka -> agregasi per menit -> Cassandra.

Membaca event perjalanan taksi (JSON) dari topic Kafka "transaksi", menghitung
ringkasan per jendela 1 menit per borough, lalu menyimpannya ke tabel Cassandra
uas.ringkasan_per_menit (lihat streaming/init.cql).

Jalankan dengan skrip: bash streaming/jalankan_streaming.sh
"""
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import StructType, StringType, DoubleType, TimestampType, BooleanType

skema = (StructType()
         .add("id_transaksi", StringType())
         .add("waktu", TimestampType())
         .add("kategori", StringType())
         .add("nilai", DoubleType())
         .add("tip", DoubleType())
         .add("zona", StringType())
         .add("bandara", BooleanType()))

spark = (SparkSession.builder.appName("UAS-Streaming")
         .config("spark.cassandra.connection.host", "cassandra")
         .config("spark.sql.session.timeZone", "UTC")   # waktu event = waktu lokal NYC, jangan digeser
         .config("spark.sql.shuffle.partitions", "4")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

mentah = (spark.readStream.format("kafka")
          .option("kafka.bootstrap.servers", "kafka:9092")
          .option("subscribe", "transaksi")
          .option("startingOffsets", "earliest")
          .option("maxOffsetsPerTrigger", 20000)   # batasi per micro-batch agar terlihat mengalir
          .option("failOnDataLoss", "false")
          .load())

event = (mentah
         .select(F.from_json(F.col("value").cast("string"), skema).alias("e"))
         .select("e.*")
         .filter(F.col("waktu").isNotNull() & F.col("kategori").isNotNull()))

per_menit = (event.withWatermark("waktu", "2 minutes")
             .groupBy(F.window("waktu", "1 minute"), "kategori")
             .agg(F.count("*").alias("jumlah"),
                  F.round(F.sum("nilai"), 2).alias("total"),
                  F.round(F.avg("nilai"), 2).alias("rata_tarif"),
                  F.round(F.sum("tip"), 2).alias("total_tip"),
                  F.sum(F.col("bandara").cast("long")).alias("ke_bandara"))
             .select(F.col("window.start").alias("waktu_mulai"), "kategori",
                     "jumlah", "total", "rata_tarif", "total_tip", "ke_bandara"))


def simpan_ke_cassandra(batch_df, batch_id):
    batch_df.persist()
    n = batch_df.count()
    (batch_df.write.format("org.apache.spark.sql.cassandra")
     .mode("append")
     .options(keyspace="uas", table="ringkasan_per_menit")
     .save())
    print(f"[batch {batch_id}] {n} baris ringkasan ditulis ke Cassandra")
    batch_df.unpersist()


kueri = (per_menit.writeStream.outputMode("update")
         .foreachBatch(simpan_ke_cassandra)
         .trigger(processingTime="10 seconds")
         .option("checkpointLocation", "hdfs://namenode:8020/user/hadoop/checkpoint/streaming")
         .start())
kueri.awaitTermination()
