#!/usr/bin/env bash
# Siapkan topic Kafka dan tabel Cassandra. Jalankan sekali setelah:
#   docker compose --profile streaming up -d
set -euo pipefail

echo "Menunggu Cassandra siap (status UN, biasanya ~1 menit)..."
until docker compose exec -T cassandra nodetool status 2>/dev/null | grep -q '^UN'; do
  sleep 5; printf '.'
done
echo " node UN."
echo "Menunggu port CQL 9042 menerima koneksi..."
until docker compose exec -T cassandra cqlsh -e "DESCRIBE KEYSPACES;" >/dev/null 2>&1; do
  sleep 5; printf '.'
done
echo " siap."

docker compose exec -T cassandra cqlsh -f /opt/streaming/init.cql
docker compose exec -T cassandra cqlsh -e "DESCRIBE TABLE uas.ringkasan_per_menit;"

docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --create --if-not-exists \
  --topic transaksi --bootstrap-server kafka:9092 --partitions 3 --replication-factor 1
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --describe \
  --topic transaksi --bootstrap-server kafka:9092
