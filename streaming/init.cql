-- Skema Cassandra untuk jalur streaming.
-- Jalankan: docker compose exec -T cassandra cqlsh -f /opt/streaming/init.cql
--
-- Desain mengikuti pola kueri (query-first design):
--   "Tampilkan jumlah perjalanan dan pendapatan per menit untuk borough X,
--    dari menit terbaru ke belakang"  -> dashboard pemantauan per borough.
--   * partition key  = kategori (borough)  -> semua menit satu borough ada di satu partisi
--   * clustering key = waktu_mulai DESC    -> baris sudah terurut terbaru dulu, tanpa ORDER BY mahal
-- Cassandra menimpa baris dengan kunci (kategori, waktu_mulai) yang sama (upsert),
-- jadi ringkasan yang diperbarui berulang oleh Spark tidak menimbulkan duplikat.

CREATE KEYSPACE IF NOT EXISTS uas
  WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1};

CREATE TABLE IF NOT EXISTS uas.ringkasan_per_menit (
  kategori     text,        -- borough jemput: Manhattan, Queens, Brooklyn, ...
  waktu_mulai  timestamp,   -- awal jendela 1 menit (waktu lokal NYC, disimpan apa adanya)
  jumlah       bigint,      -- jumlah perjalanan
  total        double,      -- total pendapatan (USD)
  rata_tarif   double,      -- rata-rata total_amount
  total_tip    double,      -- total tip (USD)
  ke_bandara   bigint,      -- jumlah perjalanan ke/dari bandara
  PRIMARY KEY ((kategori), waktu_mulai)
) WITH CLUSTERING ORDER BY (waktu_mulai DESC);
