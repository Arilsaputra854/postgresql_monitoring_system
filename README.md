# Dashboard Replikasi PostgreSQL

Dashboard visual untuk memantau replikasi PostgreSQL (1 master + 1 replica) secara **live**. Dibuat supaya kamu bisa melihat sekilas: data apa yang mengalir, seberapa cepat, dan mana yang bermasalah — tanpa harus paham semua istilah teknis (ada glosarium di bawah dashboard).

## Yang ditampilkan

- **Topologi & aliran data** — kartu Master → panah animasi → Replica, dengan status online/offline dan angka penting tiap server.
- **KPI replikasi** — keterlambatan (lag) dalam detik & byte, status streaming, mode sync.
- **Grafik tren live** — transaksi per detik (TPS) dan tren lag dari waktu ke waktu.
- **Detail posisi WAL** — rantai `sent → write → flush → replay` per replica, untuk tahu di mana keterlambatan terjadi.
- **Detail per server** — cache hit ratio, uptime, jumlah koneksi, aktivitas baris, tabel terbesar.
- **Query yang sedang berjalan** — di master dan replica, lengkap durasi.
- **Indikator kesehatan** di pojok kanan atas: Sehat / Perlu perhatian / Bermasalah.

## Cara menjalankan

Butuh **Node.js** (versi 18 ke atas) terinstall.

1. Buka folder ini di terminal.

2. Salin file konfigurasi lalu isi kredensial database kamu:

   ```
   copy .env.example .env      (Windows)
   cp .env.example .env        (Mac/Linux)
   ```

   Edit file `.env`:

   ```
   MASTER_URL=postgres://user:password@host-master:5432/nama_db
   REPLICA_URL=postgres://user:password@host-replica:5432/nama_db
   PORT=3000
   PG_SSL=false          # set true kalau DB di cloud (RDS/Supabase/Neon dll)
   POLL_INTERVAL_MS=3000 # seberapa sering data di-refresh (milidetik)
   ```

   > Alternatif tanpa URL: bisa isi terpisah `MASTER_HOST`, `MASTER_PORT`, `MASTER_USER`, `MASTER_PASSWORD`, `MASTER_DB` (lihat komentar di `.env.example`).

3. Install dependency dan jalankan:

   ```
   npm install
   npm start
   ```

4. Buka browser ke **http://localhost:3000**

Dashboard akan otomatis refresh sesuai `POLL_INTERVAL_MS`.

## Hak akses database yang dibutuhkan

Metrik dasar (koneksi, ukuran DB, TPS, tabel) jalan dengan user biasa. Untuk detail replikasi yang lengkap, user sebaiknya punya salah satu dari:

- Role `pg_monitor` (paling gampang & aman):

  ```sql
  GRANT pg_monitor TO nama_user;
  ```

- atau user `superuser`.

Tanpa itu, sebagian panel (mis. `pg_stat_wal_receiver`) mungkin kosong, tapi dashboard tetap jalan dan menampilkan sisanya.

## Catatan

- `MASTER_URL` harus mengarah ke server **primary** (yang menerima tulisan). Di sanalah view `pg_stat_replication` terisi.
- `REPLICA_URL` mengarah ke server **standby**. Lag berbasis waktu (`pg_last_xact_replay_timestamp`) dibaca dari sini.
- Kalau salah satu server belum diisi di `.env`, dashboard tetap jalan dan hanya menampilkan yang tersedia.
- Semua kredensial hanya dibaca dari `.env` di komputer kamu — tidak dikirim ke mana pun selain ke database kamu sendiri.
