"""Unduh data NYC TLC Yellow Taxi (Parquet) dan Taxi Zone Lookup ke folder data/.

Pakai:  python scripts/download_data.py                 # default: 2025-05
        python scripts/download_data.py 2025-05 2025-06 # beberapa bulan

Sumber : https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page
Lisensi: NYC Terms of Use (http://www1.nyc.gov/home/terms-of-use.page)
Tanggal unduh dicatat otomatis di data/SUMBER_DATA.txt untuk laporan.
"""
import datetime
import os
import sys
import urllib.request

BASE = "https://d37ci6vzurychx.cloudfront.net"
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DATA = os.path.join(ROOT, "data")


def unduh(url, tujuan):
    if os.path.exists(tujuan) and os.path.getsize(tujuan) > 0:
        print(f"[lewati] {os.path.basename(tujuan)} sudah ada")
        return
    print(f"[unduh] {url}")
    tmp = tujuan + ".part"
    # User-Agent diperlukan: CloudFront TLC kadang menolak request tanpa UA
    req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0 (UAS-ABD)"})
    with urllib.request.urlopen(req) as r, open(tmp, "wb") as f:
        total = int(r.headers.get("Content-Length", 0))
        dapat = 0
        while True:
            blok = r.read(1 << 20)
            if not blok:
                break
            f.write(blok)
            dapat += len(blok)
            if total:
                print(f"\r  {dapat / 1e6:7.1f} / {total / 1e6:.1f} MB", end="")
    print()
    os.replace(tmp, tujuan)


def main():
    bulan = sys.argv[1:] or ["2025-05"]
    os.makedirs(os.path.join(DATA, "trips"), exist_ok=True)
    for b in bulan:
        nama = f"yellow_tripdata_{b}.parquet"
        unduh(f"{BASE}/trip-data/{nama}", os.path.join(DATA, "trips", nama))
    unduh(f"{BASE}/misc/taxi_zone_lookup.csv", os.path.join(DATA, "taxi_zone_lookup.csv"))

    with open(os.path.join(DATA, "SUMBER_DATA.txt"), "a", encoding="utf-8") as f:
        f.write(
            f"{datetime.datetime.now():%Y-%m-%d %H:%M} | bulan: {', '.join(bulan)} | "
            "sumber: NYC TLC Trip Record Data (https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page) | "
            "lisensi: NYC Terms of Use\n"
        )
    print("Selesai. File ada di folder data/.")


if __name__ == "__main__":
    main()
