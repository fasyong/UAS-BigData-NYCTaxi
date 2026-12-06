#!/usr/bin/env python3
"""Mapper Hadoop Streaming: input "<jam>\t<total_amount>", output "<jam>\t1\t<total_amount>"."""
import sys

for baris in sys.stdin:
    bagian = baris.strip().split("\t")
    if len(bagian) != 2:
        continue
    jam, tarif = bagian
    try:
        float(tarif)
    except ValueError:
        continue
    print(f"{int(jam):02d}\t1\t{tarif}")
