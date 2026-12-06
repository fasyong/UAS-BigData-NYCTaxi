#!/usr/bin/env bash
# Jalankan job Spark Structured Streaming (Kafka -> Cassandra). Biarkan terminal ini terbuka;
# kirim event dari terminal lain dengan: bash streaming/kirim_event.sh
# Hentikan dengan Ctrl+C.
#
# Versi paket Kafka harus sama dengan versi Spark (3.5.9); konektor Cassandra 3.5.1 untuk Spark 3.5.
# Pemakaian pertama mengunduh paket dari Maven (butuh internet, ~1-2 menit).
set -euo pipefail

docker compose exec -T spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --total-executor-cores 1 --executor-memory 1g \
  --conf spark.jars.ivy=/tmp/.ivy2 \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.9,com.datastax.spark:spark-cassandra-connector_2.12:3.5.1 \
  /opt/jobs/streaming.py
