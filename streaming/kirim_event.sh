#!/usr/bin/env bash
# Kirim event JSON Lines ke Kafka secara bertahap supaya terlihat seperti aliran nyata.
# Syarat: jobs/04_siapkan_event.py sudah dijalankan (event ada di HDFS /user/hadoop/event_jsonl).
#
# Pakai: bash streaming/kirim_event.sh [baris_per_bagian] [jeda_detik]
#        default: 10000 baris per bagian, jeda 5 detik
set -euo pipefail
PER_BAGIAN=${1:-10000}
JEDA=${2:-5}

# 1. Ambil file event dari HDFS lalu pecah jadi beberapa bagian (dikerjakan di container namenode)
docker compose exec -T namenode bash -c "
  rm -rf /data/event && mkdir -p /data/event &&
  hdfs dfs -cat /user/hadoop/event_jsonl/part-* > /data/event/event.jsonl &&
  cd /data/event && split -l $PER_BAGIAN -d -a 3 --additional-suffix=.jsonl event.jsonl bagian_ &&
  rm event.jsonl && ls | wc -l
"

TOTAL=0
BAGIAN=(data/event/bagian_*.jsonl)
echo "Mengirim ${#BAGIAN[@]} bagian ke topic 'transaksi' (jeda ${JEDA}s)..."
for f in "${BAGIAN[@]}"; do
  docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh \
    --bootstrap-server kafka:9092 --topic transaksi < "$f"
  N=$(wc -l < "$f"); TOTAL=$((TOTAL + N))
  echo "  $(date +%H:%M:%S)  $(basename "$f"): $N event  (total $TOTAL)"
  sleep "$JEDA"
done
echo "Selesai: $TOTAL event terkirim."

# Bukti jumlah pesan di topic (offset akhir per partisi)
docker compose exec -T kafka /opt/kafka/bin/kafka-get-offsets.sh \
  --bootstrap-server kafka:9092 --topic transaksi
