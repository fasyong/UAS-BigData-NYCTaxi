#!/usr/bin/env python3
"""Reducer Hadoop Streaming: jumlah perjalanan, total & rata-rata pendapatan per jam.
Output: "<jam>\t<jumlah>\t<total>\t<rata_rata>"."""
import sys

jam_aktif, n, total = None, 0, 0.0


def tulis():
    if jam_aktif is not None:
        print(f"{jam_aktif}\t{n}\t{total:.2f}\t{total / n:.2f}")


for baris in sys.stdin:
    jam, hitung, tarif = baris.strip().split("\t")
    if jam != jam_aktif:
        tulis()
        jam_aktif, n, total = jam, 0, 0.0
    n += int(hitung)
    total += float(tarif)
tulis()
