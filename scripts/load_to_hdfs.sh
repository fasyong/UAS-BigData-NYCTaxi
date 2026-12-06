#!/usr/bin/env bash
# Muat data dari folder data/ ke HDFS. Jalankan dari folder proyek (Git Bash / WSL / Linux / macOS).
# Ulangi setiap kali klaster dibuat ulang (docker compose down menghapus isi HDFS).
set -euo pipefail

echo "Menunggu NameNode keluar dari safe mode..."
docker compose exec -T namenode hdfs dfsadmin -safemode wait

# Perintah dijalankan di dalam container (bash -c) agar wildcard *.parquet dibaca di sisi container
docker compose exec -T namenode bash -c '
  hdfs dfs -mkdir -p /user/hadoop/raw/trips /user/hadoop/raw/zones &&
  hdfs dfs -put -f /data/trips/*.parquet /user/hadoop/raw/trips/ &&
  hdfs dfs -put -f /data/taxi_zone_lookup.csv /user/hadoop/raw/zones/ &&
  echo "Isi HDFS:" &&
  hdfs dfs -ls -h -R /user/hadoop/raw
'
