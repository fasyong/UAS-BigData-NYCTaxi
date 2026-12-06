#!/usr/bin/env bash
# macOS: klik dua kali di Finder untuk menjalankan seluruh pipeline wajib. Log: logs/run_all.log
# Bila diblokir Gatekeeper: klik kanan > Open, atau jalankan `bash run_all.sh` di Terminal.
cd "$(dirname "$0")"
mkdir -p logs
MULAI=${1:-}
[ -z "$MULAI" ] && [ -s mulai_dari.txt ] && MULAI=$(tr -d '[:space:]' < mulai_dari.txt)
MULAI=${MULAI:-0}
echo "Menjalankan pipeline mulai langkah $MULAI ... (log di logs/run_all.log)"
bash run_all.sh "$MULAI" 2>&1 | tee -a logs/run_all.log
echo
read -r -p "Selesai. Tekan Enter untuk menutup jendela ini..." _
