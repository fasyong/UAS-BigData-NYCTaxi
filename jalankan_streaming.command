#!/usr/bin/env bash
# macOS: klik dua kali di Finder untuk menjalankan jalur bonus Kafka + Cassandra. Log: logs/run_streaming.log
# Bila diblokir Gatekeeper: klik kanan > Open, atau jalankan `bash run_streaming.sh` di Terminal.
cd "$(dirname "$0")"
mkdir -p logs
bash run_streaming.sh 2>&1 | tee logs/run_streaming.log
echo
read -r -p "Selesai. Tekan Enter untuk menutup jendela ini..." _
