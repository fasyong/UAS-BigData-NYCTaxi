"""Buat grafik dari hasil analisis (data/hasil/*) ke folder grafik/.

Jalankan di laptop (bukan di container) setelah scripts/export_hasil.sh:
  pip install pandas matplotlib
  python scripts/visualisasi.py
"""
import glob
import os

import matplotlib.pyplot as plt
import pandas as pd

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
HASIL = os.path.join(ROOT, "data", "hasil")
GRAFIK = os.path.join(ROOT, "grafik")
os.makedirs(GRAFIK, exist_ok=True)


def baca(nama):
    f = glob.glob(os.path.join(HASIL, nama, "part-*.csv"))
    if not f:
        print(f"[lewati] {nama} belum ada")
        return None
    return pd.read_csv(f[0])


def simpan(fig, nama):
    p = os.path.join(GRAFIK, nama + ".png")
    fig.tight_layout()
    fig.savefig(p, dpi=150)
    plt.close(fig)
    print("[ok]", p)


URUT_HARI = ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"]

# Q1 - heatmap jam x hari
d = baca("q1_permintaan_jam_hari")
if d is not None:
    pv = d.pivot(index="hari", columns="jam", values="rata_perjalanan_per_hari").reindex(URUT_HARI)
    fig, ax = plt.subplots(figsize=(12, 4))
    im = ax.imshow(pv.values, aspect="auto", cmap="Blues")
    ax.set_xticks(range(24)); ax.set_xticklabels(range(24))
    ax.set_yticks(range(len(pv.index))); ax.set_yticklabels(pv.index)
    ax.set_xlabel("Jam penjemputan"); ax.set_title("Q1. Rata-rata perjalanan per hari menurut jam dan hari")
    fig.colorbar(im, ax=ax, label="perjalanan")
    simpan(fig, "q1_heatmap_jam_hari")

d = baca("q1_tren_harian")
if d is not None:
    d["tanggal"] = pd.to_datetime(d["tanggal"])
    fig, ax = plt.subplots(figsize=(11, 3.5))
    ax.plot(d["tanggal"], d["jumlah_perjalanan"], marker="o", ms=3)
    ax.set_title("Q1. Jumlah perjalanan harian"); ax.set_ylabel("perjalanan")
    simpan(fig, "q1_tren_harian")

# Q2 - zona teratas
d = baca("q2_zona_teratas")
if d is not None:
    d = d.head(15).iloc[::-1]
    fig, ax = plt.subplots(figsize=(9, 6))
    ax.barh(d["zona_jemput"], d["pendapatan"] / 1e6)
    ax.set_xlabel("Pendapatan (juta USD)"); ax.set_title("Q2. 15 zona jemput dengan pendapatan terbesar")
    simpan(fig, "q2_zona_teratas")

# Q3 - tip per jarak dan per jam
d = baca("q3_tip_per_jarak")
if d is not None:
    fig, ax = plt.subplots(figsize=(7, 4))
    ax.bar(d["kelompok_jarak"], d["median_persen_tip"])
    ax.set_ylabel("Median tip (% dari tarif)"); ax.set_title("Q3. Tip menurut jarak (pembayaran kartu)")
    plt.setp(ax.get_xticklabels(), rotation=20)
    simpan(fig, "q3_tip_per_jarak")

d = baca("q3_tip_per_jam")
if d is not None:
    fig, ax = plt.subplots(figsize=(9, 3.5))
    ax.plot(d["jam"], d["rata_persen_tip"], marker="o")
    ax.set_xticks(range(24)); ax.set_xlabel("Jam"); ax.set_ylabel("Rata-rata tip (%)")
    ax.set_title("Q3. Rata-rata persentase tip per jam")
    simpan(fig, "q3_tip_per_jam")

# Q4 - bandara
d = baca("q4_bandara")
if d is not None:
    d = d[d["bandara"] != "Non-bandara"]
    fig, ax = plt.subplots(figsize=(7, 4))
    x = range(len(d))
    ax.bar([i - 0.2 for i in x], d["persen_perjalanan"], width=0.4, label="% perjalanan")
    ax.bar([i + 0.2 for i in x], d["persen_pendapatan"], width=0.4, label="% pendapatan")
    ax.set_xticks(list(x)); ax.set_xticklabels(d["bandara"]); ax.legend()
    ax.set_title("Q4. Porsi perjalanan vs pendapatan dari bandara")
    simpan(fig, "q4_bandara")

# Q5 - biaya CBD
d = baca("q5_biaya_cbd")
if d is not None:
    fig, ax = plt.subplots(figsize=(7, 4))
    ax.bar(d["borough"], d["persen_kena_cbd"])
    ax.set_ylabel("% perjalanan kena biaya CBD"); ax.set_title("Q5. Paparan biaya kemacetan CBD per borough")
    plt.setp(ax.get_xticklabels(), rotation=20)
    simpan(fig, "q5_biaya_cbd")


# Laporan pembersihan data
d = baca("laporan_cleaning")
if d is not None:
    d = d.sort_values("urutan")
    fig, ax = plt.subplots(figsize=(9, 4))
    ax.barh(d["langkah"][::-1], d["jumlah_baris"][::-1] / 1e6)
    for y, v in enumerate(d["jumlah_baris"][::-1]):
        ax.text(v / 1e6, y, f" {v:,}", va="center", fontsize=8)
    ax.set_xlabel("Jumlah baris (juta)"); ax.set_title("Jumlah baris di setiap langkah pembersihan")
    simpan(fig, "0_laporan_cleaning")

# Hasil MapReduce (wordcount zona)
f = glob.glob(os.path.join(HASIL, "output_mr", "wordcount_zona", "part-r-*"))
if f:
    mr = pd.concat([pd.read_csv(x, sep="\t", header=None, names=["zona", "jumlah"]) for x in f])
    mr = mr.sort_values("jumlah", ascending=False).head(15).iloc[::-1]
    fig, ax = plt.subplots(figsize=(9, 6))
    ax.barh(mr["zona"].str.replace("_", " "), mr["jumlah"])
    ax.set_xlabel("Jumlah perjalanan"); ax.set_title("MapReduce: 15 zona jemput dengan perjalanan terbanyak")
    simpan(fig, "mr_wordcount_zona")

# Evaluasi MLlib
d = baca("ml_evaluasi")
if d is not None:
    fig, axs = plt.subplots(1, 2, figsize=(9, 3.5))
    axs[0].bar(d["model"], d["rmse"]); axs[0].set_title("RMSE (USD, lebih kecil lebih baik)")
    axs[1].bar(d["model"], d["r2"]); axs[1].set_title("R² (lebih besar lebih baik)"); axs[1].set_ylim(0, 1)
    fig.suptitle("MLlib: prediksi tarif")
    simpan(fig, "ml_evaluasi")

print("Selesai. Grafik ada di folder grafik/.")
