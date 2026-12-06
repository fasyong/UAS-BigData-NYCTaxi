#!/usr/bin/env bash
# Menjalankan seluruh jalur wajib dari awal sampai akhir, log ke logs/run_all.log.
# Pakai (Git Bash / macOS Terminal / Linux): bash run_all.sh [langkah_mulai]   contoh: bash run_all.sh 4
set -uo pipefail
export MSYS_NO_PATHCONV=1   # cegah Git Bash mengubah /opt/... jadi C:/Program Files/Git/opt/...
cd "$(dirname "$0")"
MULAI=${1:-0}
BULAN=${BULAN:-2025-05}
SUBMIT="docker compose exec -T spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --executor-memory 1g"

tahap() { echo; echo "=================== [$(date '+%H:%M:%S')] LANGKAH $1: $2 ==================="; }
gagal() { echo "!!! GAGAL di langkah $1 (exit $2). Lanjutkan setelah diperbaiki: bash run_all.sh $1"; echo "STATUS: GAGAL $1"; exit "$2"; }
jalan() { local no=$1; shift; "$@" || gagal "$no" $?; }

if [ "$MULAI" -le 0 ]; then
  tahap 0 "Menunggu Docker Desktop siap"
  if [ "$(uname)" = "Darwin" ] && ! docker info >/dev/null 2>&1; then open -a Docker || true; fi
  for i in $(seq 1 60); do docker info >/dev/null 2>&1 && break; sleep 5; done
  jalan 0 docker info --format 'Docker {{.ServerVersion}}, RAM {{.MemTotal}} byte, CPU {{.NCPU}}'
fi

if [ "$MULAI" -le 1 ]; then
  tahap 1 "Unduh data NYC TLC ($BULAN) + Taxi Zone Lookup"
  mkdir -p data/trips
  F=data/trips/yellow_tripdata_${BULAN}.parquet
  [ -s "$F" ] || jalan 1 curl -fL --retry 3 -A "Mozilla/5.0 (UAS-ABD)" -o "$F" "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_${BULAN}.parquet"
  [ -s data/taxi_zone_lookup.csv ] || jalan 1 curl -fL --retry 3 -A "Mozilla/5.0 (UAS-ABD)" -o data/taxi_zone_lookup.csv "https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv"
  echo "$(date '+%Y-%m-%d %H:%M') | bulan: $BULAN | sumber: NYC TLC Trip Record Data (https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page) | lisensi: NYC Terms of Use" >> data/SUMBER_DATA.txt
  ls -la data/trips data/taxi_zone_lookup.csv
fi

if [ "$MULAI" -le 2 ]; then
  tahap 2 "docker compose up -d (pertama kali mengunduh image, beberapa menit)"
  jalan 2 docker compose up -d
  sleep 20
  docker compose ps
fi

if [ "$MULAI" -le 3 ]; then
  tahap 3 "Muat data ke HDFS"
  jalan 3 bash scripts/load_to_hdfs.sh
  docker compose exec -T namenode hdfs dfsadmin -report | grep -E "Live datanodes|DFS Used"
fi

if [ "$MULAI" -le 4 ]; then
  tahap 4 "Spark: pembersihan data (01_cleaning.py)"
  jalan 4 $SUBMIT /opt/jobs/01_cleaning.py
fi

if [ "$MULAI" -le 5 ]; then
  tahap 5 "MapReduce di YARN"
  jalan 5 bash mapreduce/run_mapreduce.sh
fi

if [ "$MULAI" -le 6 ]; then
  tahap 6 "Spark: analisis bisnis Q1-Q5 (02_analisis.py)"
  jalan 6 $SUBMIT /opt/jobs/02_analisis.py
fi

if [ "$MULAI" -le 7 ]; then
  tahap 7 "Spark MLlib (03_mllib_prediksi_tarif.py)"
  docker compose exec -T -u root spark-master pip install -q numpy
  docker compose exec -T -u root spark-worker pip install -q numpy
  jalan 7 $SUBMIT /opt/jobs/03_mllib_prediksi_tarif.py
fi

if [ "$MULAI" -le 8 ]; then
  tahap 8 "Ekspor hasil CSV ke data/hasil"
  jalan 8 bash scripts/export_hasil.sh
fi

echo; echo "STATUS: SELESAI SEMUA $(date '+%H:%M:%S')"
