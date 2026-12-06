#!/usr/bin/env bash
# Ambil semua hasil CSV dari HDFS ke folder data/hasil/ (untuk visualisasi di laptop).
set -euo pipefail
docker compose exec -T namenode bash -c '
  rm -rf /data/hasil && mkdir -p /data/hasil &&
  hdfs dfs -get /user/hadoop/output_csv/* /data/hasil/ &&
  (hdfs dfs -test -d /user/hadoop/output_mr && hdfs dfs -get /user/hadoop/output_mr /data/hasil/ || true) &&
  ls -R /data/hasil | head -50
'
echo "Hasil tersalin ke folder data/hasil/"
