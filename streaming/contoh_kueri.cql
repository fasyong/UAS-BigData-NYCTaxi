-- Contoh kueri untuk demo / laporan.
-- Jalankan: docker compose exec -T cassandra cqlsh -f /opt/streaming/contoh_kueri.cql

-- 1. 20 baris pertama (cek data sudah masuk)
SELECT * FROM uas.ringkasan_per_menit LIMIT 20;

-- 2. 10 menit terakhir untuk Manhattan (pola kueri utama, terurut tanpa ORDER BY)
SELECT waktu_mulai, jumlah, total, rata_tarif, ke_bandara
FROM uas.ringkasan_per_menit
WHERE kategori = 'Manhattan'
LIMIT 10;

-- 3. Rentang waktu tertentu untuk Queens (memanfaatkan clustering key)
SELECT waktu_mulai, jumlah, total
FROM uas.ringkasan_per_menit
WHERE kategori = 'Queens'
  AND waktu_mulai >= '2025-05-01 08:00:00+0000'
  AND waktu_mulai <  '2025-05-01 09:00:00+0000';

-- 4. Jumlah menit yang sudah terekam per borough
SELECT kategori, COUNT(*) AS menit_terekam, SUM(jumlah) AS total_perjalanan
FROM uas.ringkasan_per_menit
WHERE kategori IN ('Manhattan', 'Queens', 'Brooklyn', 'Bronx', 'Staten Island', 'EWR')
GROUP BY kategori;
