#!/usr/bin/env bash
# Jalur bonus otomatis: Kafka -> Spark Structured Streaming -> Cassandra. Log: logs/run_streaming.log
set -uo pipefail
export MSYS_NO_PATHCONV=1
export COMPOSE_PROFILES=streaming
cd "$(dirname "$0")"
SUBMIT="docker compose exec -T spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --executor-memory 1g"
tahap() { echo; echo "=================== [$(date '+%H:%M:%S')] $1 ==================="; }
gagal() { echo "!!! GAGAL: $1"; echo "STATUS: GAGAL"; exit 1; }

tahap "S1: Matikan YARN sementara (hemat RAM), nyalakan Kafka + Cassandra"
docker compose stop resourcemanager nodemanager
docker compose up -d kafka cassandra || gagal "compose up kafka/cassandra"
docker compose ps

tahap "S2: Siapkan topic Kafka dan tabel Cassandra"
bash streaming/siapkan_streaming.sh || gagal "siapkan_streaming"

tahap "S3: Siapkan event JSON Lines dari data bersih (2 hari pertama)"
docker compose exec -T namenode hdfs dfs -rm -r -f /user/hadoop/checkpoint/streaming
$SUBMIT /opt/jobs/04_siapkan_event.py 2 2>&1 | grep -v -E " INFO | WARN " || gagal "04_siapkan_event"

tahap "S4: Jalankan job streaming di latar belakang (log: logs/streaming_job.log)"
bash streaming/jalankan_streaming.sh > logs/streaming_job.log 2>&1 &
for i in $(seq 1 60); do
  grep -q -E "batch 0\]|Exception|Error:" logs/streaming_job.log 2>/dev/null && break; sleep 5
done
grep -E "batch|Exception|Error:" logs/streaming_job.log | head -5

tahap "S5: Kirim event ke Kafka bertahap"
bash streaming/kirim_event.sh 10000 5 || gagal "kirim_event"

tahap "S6: Tunggu micro-batch terakhir diproses"
sleep 45
grep -E "^\[batch" logs/streaming_job.log | tail -8

tahap "S7: Hasil di Cassandra"
docker compose exec -T cassandra cqlsh -f /opt/streaming/contoh_kueri.cql

tahap "S8: Hentikan job streaming"
docker compose restart spark-master spark-worker
echo; echo "STATUS: SELESAI STREAMING $(date '+%H:%M:%S')"
