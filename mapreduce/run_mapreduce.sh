#!/usr/bin/env bash
# Job MapReduce di YARN. Jalankan dari folder proyek SETELAH jobs/01_cleaning.py
# (job itu menulis input teks ke /user/hadoop/mr_input/).
set -euo pipefail
RM="docker compose exec -T resourcemanager"
VER=3.4.2

# 0. Uji YARN dengan contoh pi (sesuai instruksi UAS)
$RM yarn jar /opt/hadoop/share/hadoop/mapreduce/hadoop-mapreduce-examples-$VER.jar pi 10 15

# 1. WAJIB: wordcount bawaan Hadoop -> jumlah perjalanan per zona jemput
$RM hdfs dfs -rm -r -f /user/hadoop/output_mr/wordcount_zona
$RM yarn jar /opt/hadoop/share/hadoop/mapreduce/hadoop-mapreduce-examples-$VER.jar wordcount \
    /user/hadoop/mr_input/pickup_zone /user/hadoop/output_mr/wordcount_zona
echo "== 15 zona dengan perjalanan terbanyak (hasil MapReduce) =="
$RM bash -c "hdfs dfs -cat /user/hadoop/output_mr/wordcount_zona/part-r-* | sort -t\$'\t' -k2,2nr | head -15"

# 2. OPSIONAL: Hadoop Streaming dengan Python (perjalanan & pendapatan per jam).
#    Butuh python3 di container nodemanager; dilewati otomatis jika tidak ada.
if docker compose exec -T nodemanager bash -c "command -v python3" >/dev/null 2>&1; then
  $RM hdfs dfs -rm -r -f /user/hadoop/output_mr/streaming_jam
  $RM yarn jar /opt/hadoop/share/hadoop/tools/lib/hadoop-streaming-$VER.jar \
      -files /opt/mapreduce/mapper_jam.py,/opt/mapreduce/reducer_jam.py \
      -mapper "python3 mapper_jam.py" -reducer "python3 reducer_jam.py" \
      -input /user/hadoop/mr_input/jam_tarif -output /user/hadoop/output_mr/streaming_jam
  echo "== Perjalanan & pendapatan per jam (Hadoop Streaming) =="
  $RM bash -c "hdfs dfs -cat /user/hadoop/output_mr/streaming_jam/part-*"
else
  echo "[info] python3 tidak ada di nodemanager, Hadoop Streaming dilewati (wordcount sudah cukup untuk syarat MapReduce)."
fi
