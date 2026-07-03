import express from "express";
import pg from "pg";
import dotenv from "dotenv";
import { fileURLToPath } from "url";
import path from "path";

dotenv.config();

const { Pool } = pg;
const __dirname = path.dirname(fileURLToPath(import.meta.url));

const PORT = process.env.PORT || 3000;
const USE_SSL = String(process.env.PG_SSL || "false").toLowerCase() === "true";
const POLL_INTERVAL_MS = Number(process.env.POLL_INTERVAL_MS || 3000);
const MAX_REPLICAS = Number(process.env.MAX_REPLICAS || 50);

// ---------- Bangun konfigurasi koneksi ----------
function buildConfig(prefix) {
  const url = process.env[`${prefix}_URL`];
  const base = { max: 4, connectionTimeoutMillis: 5000, statement_timeout: 8000 };
  if (USE_SSL) base.ssl = { rejectUnauthorized: false };
  if (url && url.trim()) return { ...base, connectionString: url.trim() };
  const host = process.env[`${prefix}_HOST`];
  if (!host) return null;
  return {
    ...base,
    host,
    port: Number(process.env[`${prefix}_PORT`] || 5432),
    user: process.env[`${prefix}_USER`],
    password: process.env[`${prefix}_PASSWORD`],
    database: process.env[`${prefix}_DB`] || undefined,
  };
}

// ---------- Temukan semua replica yang dikonfigurasi ----------
// Mendukung:
//   REPLICA_URL / REPLICA_HOST           → replica #1 (legacy, kompatibel mundur)
//   REPLICA_1_URL ... REPLICA_N_URL      → banyak replica
//   REPLICA_n_LABEL                       → label khusus (opsional)
function discoverReplicas() {
  const found = [];
  const seen = new Set();

  const push = (prefix) => {
    if (seen.has(prefix)) return;
    const cfg = buildConfig(prefix);
    if (cfg) {
      seen.add(prefix);
      found.push({ prefix, cfg });
    }
  };

  // legacy tanpa nomor dianggap replica pertama
  push("REPLICA");
  for (let i = 1; i <= MAX_REPLICAS; i++) push(`REPLICA_${i}`);

  return found.map((r, idx) => {
    const n = idx + 1;
    const label =
      process.env[`${r.prefix}_LABEL`] ||
      (found.length === 1 ? "Replica (Standby)" : `Replica ${n} (Standby)`);
    return { key: `replica${n}`, label, cfg: r.cfg };
  });
}

const servers = [];
const masterCfg = buildConfig("MASTER");
if (masterCfg) servers.push({ key: "master", label: "Master (Primary)", pool: new Pool(masterCfg) });

// Ambil host dari config (untuk mencocokkan dengan client_addr di master)
function hostOf(cfg) {
  if (!cfg) return null;
  if (cfg.host) return cfg.host;
  if (cfg.connectionString) {
    try {
      return new URL(cfg.connectionString).hostname || null;
    } catch {
      return null;
    }
  }
  return null;
}

const replicaDefs = discoverReplicas();
for (const r of replicaDefs) {
  servers.push({
    key: r.key,
    label: r.label,
    isReplica: true,
    _host: hostOf(r.cfg),
    pool: new Pool(r.cfg),
  });
}

if (servers.length === 0) {
  console.warn("\n⚠️  Belum ada koneksi terkonfigurasi. Isi MASTER_URL / REPLICA_URL di file .env\n");
}

// Simpan snapshot terakhir untuk hitung TPS & throughput WAL
const lastSnap = {};

// ---------- Helper query aman ----------
async function q(pool, text) {
  const client = await pool.connect();
  try {
    const r = await client.query(text);
    return r.rows;
  } finally {
    client.release();
  }
}

function toNum(v) {
  if (v === null || v === undefined) return null;
  const n = Number(v);
  return Number.isNaN(n) ? null : n;
}

// ---------- Kumpulkan metrik umum tiap server ----------
async function getServerMetrics(srv) {
  const out = { key: srv.key, label: srv.label, online: false, errors: {} };

  try {
    const rows = await q(srv.pool, `
      SELECT
        pg_is_in_recovery()                              AS in_recovery,
        current_setting('server_version')               AS version,
        current_database()                               AS db,
        pg_database_size(current_database())             AS db_size_bytes,
        (SELECT count(*) FROM pg_stat_activity)          AS conn_total,
        (SELECT count(*) FROM pg_stat_activity WHERE state='active')      AS conn_active,
        (SELECT count(*) FROM pg_stat_activity WHERE state='idle')        AS conn_idle,
        (SELECT count(*) FROM pg_stat_activity WHERE wait_event_type IS NOT NULL AND state='active') AS conn_waiting,
        (SELECT setting::int FROM pg_settings WHERE name='max_connections') AS max_conn,
        extract(epoch FROM (now() - pg_postmaster_start_time()))          AS uptime_sec
    `);
    const r = rows[0] || {};
    out.online = true;
    out.role = r.in_recovery ? "replica" : "master";
    out.version = r.version;
    out.db = r.db;
    out.dbSizeBytes = toNum(r.db_size_bytes);
    out.connTotal = toNum(r.conn_total);
    out.connActive = toNum(r.conn_active);
    out.connIdle = toNum(r.conn_idle);
    out.connWaiting = toNum(r.conn_waiting);
    out.maxConn = toNum(r.max_conn);
    out.uptimeSec = toNum(r.uptime_sec);
  } catch (e) {
    out.errors.base = e.message;
    return out; // kalau dasar gagal, tidak usah lanjut
  }

  // Cache hit ratio & TPS dari pg_stat_database
  try {
    const rows = await q(srv.pool, `
      SELECT
        xact_commit + xact_rollback AS xacts,
        blks_hit, blks_read,
        tup_inserted, tup_updated, tup_deleted, tup_fetched, tup_returned
      FROM pg_stat_database WHERE datname = current_database()
    `);
    const r = rows[0] || {};
    const xacts = toNum(r.xacts);
    const returned = toNum(r.tup_returned);
    const fetched = toNum(r.tup_fetched);
    const hit = toNum(r.blks_hit) || 0;
    const read = toNum(r.blks_read) || 0;
    out.cacheHitRatio = hit + read > 0 ? (hit / (hit + read)) * 100 : null;
    out.rowActivity = {
      inserted: toNum(r.tup_inserted),
      updated: toNum(r.tup_updated),
      deleted: toNum(r.tup_deleted),
      fetched,
      returned,
    };

    const now = Date.now();
    const prev = lastSnap[srv.key];
    const rate = (cur, key) => {
      if (!prev || cur == null || prev[key] == null) return null;
      const dt = (now - prev.ts) / 1000;
      const d = cur - prev[key];
      return dt > 0 && d >= 0 ? d / dt : 0;
    };
    out.tps = rate(xacts, "xacts");
    // baris yang dipindai (returned) & dikembalikan ke klien (fetched) per detik
    // proxy aktivitas BACA — penting untuk replica read-only seperti target Odoo
    out.rowsReturnedPerSec = rate(returned, "returned");
    out.rowsFetchedPerSec = rate(fetched, "fetched");
    lastSnap[srv.key] = { ts: now, xacts, returned, fetched };
  } catch (e) {
    out.errors.stats = e.message;
  }

  // Tabel terbesar
  try {
    const rows = await q(srv.pool, `
      SELECT
        schemaname || '.' || relname AS name,
        pg_total_relation_size(relid) AS total_bytes,
        n_live_tup AS live_rows
      FROM pg_stat_user_tables
      ORDER BY pg_total_relation_size(relid) DESC
      LIMIT 8
    `);
    out.topTables = rows.map((t) => ({
      name: t.name,
      totalBytes: toNum(t.total_bytes),
      liveRows: toNum(t.live_rows),
    }));
  } catch (e) {
    out.errors.tables = e.message;
  }

  // Query aktif yang sedang berjalan
  try {
    const rows = await q(srv.pool, `
      SELECT pid, usename AS usr, state,
             extract(epoch FROM (now() - query_start)) AS dur_sec,
             wait_event_type AS wait_type,
             left(regexp_replace(query, '\\s+', ' ', 'g'), 140) AS query
      FROM pg_stat_activity
      WHERE state = 'active' AND pid <> pg_backend_pid() AND query NOT ILIKE '%pg_stat_activity%'
      ORDER BY dur_sec DESC NULLS LAST
      LIMIT 6
    `);
    out.activeQueries = rows.map((r) => ({
      pid: r.pid, usr: r.usr, state: r.state,
      durSec: toNum(r.dur_sec), waitType: r.wait_type, query: r.query,
    }));
  } catch (e) {
    out.errors.activity = e.message;
  }

  return out;
}

// ---------- Metrik replikasi dari sisi MASTER ----------
async function getMasterReplication(pool) {
  const res = { currentWalLsn: null, replicas: [] };
  try {
    const cur = await q(pool, `
      SELECT pg_current_wal_lsn() AS lsn,
             pg_wal_lsn_diff(pg_current_wal_lsn(), '0/0') AS wal_bytes_total`);
    res.currentWalLsn = cur[0]?.lsn || null;
    // Hitung throughput WAL (byte/detik) dari selisih antar polling
    const walTotal = toNum(cur[0]?.wal_bytes_total);
    const now = Date.now();
    const prev = lastSnap.__masterWal;
    if (prev && walTotal !== null && prev.wal !== null) {
      const dt = (now - prev.ts) / 1000;
      const dw = walTotal - prev.wal;
      res.walBytesPerSec = dt > 0 && dw >= 0 ? dw / dt : 0;
    } else {
      res.walBytesPerSec = null;
    }
    lastSnap.__masterWal = { ts: now, wal: walTotal };
  } catch (e) { res.error = e.message; }

  try {
    const rows = await q(pool, `
      SELECT
        client_addr, application_name AS app, state, sync_state,
        sent_lsn, write_lsn, flush_lsn, replay_lsn,
        pg_wal_lsn_diff(pg_current_wal_lsn(), sent_lsn)   AS send_lag_bytes,
        pg_wal_lsn_diff(sent_lsn, replay_lsn)             AS replay_lag_bytes,
        pg_wal_lsn_diff(pg_current_wal_lsn(), replay_lsn) AS total_lag_bytes,
        extract(epoch FROM write_lag)  AS write_lag_sec,
        extract(epoch FROM flush_lag)  AS flush_lag_sec,
        extract(epoch FROM replay_lag) AS replay_lag_sec
      FROM pg_stat_replication
    `);
    res.replicas = rows.map((r) => ({
      clientAddr: r.client_addr,
      app: r.app,
      state: r.state,
      syncState: r.sync_state,
      sentLsn: r.sent_lsn,
      writeLsn: r.write_lsn,
      flushLsn: r.flush_lsn,
      replayLsn: r.replay_lsn,
      sendLagBytes: toNum(r.send_lag_bytes),
      replayLagBytes: toNum(r.replay_lag_bytes),
      totalLagBytes: toNum(r.total_lag_bytes),
      writeLagSec: toNum(r.write_lag_sec),
      flushLagSec: toNum(r.flush_lag_sec),
      replayLagSec: toNum(r.replay_lag_sec),
    }));
  } catch (e) {
    res.error = e.message;
  }
  return res;
}

// ---------- Status dari sisi REPLICA ----------
async function getReplicaStatus(pool) {
  const res = {};
  try {
    const rows = await q(pool, `
      SELECT
        pg_is_in_recovery()                          AS in_recovery,
        pg_last_wal_receive_lsn()                    AS receive_lsn,
        pg_last_wal_replay_lsn()                     AS replay_lsn,
        pg_last_xact_replay_timestamp()              AS last_replay_ts,
        extract(epoch FROM (now() - pg_last_xact_replay_timestamp())) AS lag_seconds,
        CASE WHEN pg_last_wal_receive_lsn() IS NOT NULL AND pg_last_wal_replay_lsn() IS NOT NULL
             THEN pg_wal_lsn_diff(pg_last_wal_receive_lsn(), pg_last_wal_replay_lsn())
             ELSE NULL END                           AS apply_lag_bytes
    `);
    const r = rows[0] || {};
    res.inRecovery = r.in_recovery;
    res.receiveLsn = r.receive_lsn;
    res.replayLsn = r.replay_lsn;
    res.lastReplayTs = r.last_replay_ts;
    res.lagSeconds = toNum(r.lag_seconds);
    res.applyLagBytes = toNum(r.apply_lag_bytes);
  } catch (e) {
    res.error = e.message;
  }

  // WAL receiver detail (kalau punya izin)
  try {
    const rows = await q(pool, `
      SELECT status, sender_host, sender_port, slot_name,
             extract(epoch FROM (now() - last_msg_receipt_time)) AS last_msg_sec
      FROM pg_stat_wal_receiver
    `);
    if (rows[0]) {
      res.walReceiver = {
        status: rows[0].status,
        senderHost: rows[0].sender_host,
        senderPort: rows[0].sender_port,
        slotName: rows[0].slot_name,
        lastMsgSec: toNum(rows[0].last_msg_sec),
      };
    }
  } catch (e) {
    // view mungkin butuh superuser; abaikan diam-diam
  }
  return res;
}

// Cocokkan status sisi-master (pg_stat_replication) dengan satu replica
// berdasarkan alamat/host koneksinya. Membantu memetakan lag master→replica.
function matchMasterRow(replication, srv) {
  if (!replication?.replicas?.length) return null;
  const host = srv._host;
  if (!host) return null;
  return (
    replication.replicas.find((r) => r.clientAddr && host && r.clientAddr === host) ||
    null
  );
}

// ---------- Kumpulkan seluruh snapshot ----------
async function collectSnapshot() {
  const snapshot = { ts: new Date().toISOString(), pollIntervalMs: POLL_INTERVAL_MS, servers: [] };

  const results = await Promise.all(servers.map((s) => getServerMetrics(s)));
  snapshot.servers = results;

  const masterSrv = servers.find((s) => s.key === "master");
  const replicaSrvs = servers.filter((s) => s.isReplica);

  if (masterSrv) {
    const m = results.find((r) => r.key === "master");
    if (m && m.online) snapshot.replication = await getMasterReplication(masterSrv.pool);
  }

  // Status tiap replica (paralel)
  const replicaStatuses = await Promise.all(
    replicaSrvs.map(async (s) => {
      const r = results.find((x) => x.key === s.key);
      let status = null;
      if (r && r.online) status = await getReplicaStatus(s.pool);
      const masterRow = matchMasterRow(snapshot.replication, s);
      return {
        key: s.key,
        label: s.label,
        online: !!(r && r.online),
        status,
        masterRow,
      };
    })
  );
  snapshot.replicas = replicaStatuses;

  // Ringkas kesehatan gabungan semua replica
  let health = "unknown";
  if (servers.length) {
    if (results.some((r) => !r.online)) {
      health = "bad";
    } else {
      // semua server online
      let worst = "good";
      const bump = (lvl) => {
        const order = { good: 0, warn: 1, bad: 2 };
        if (order[lvl] > order[worst]) worst = lvl;
      };

      if (masterSrv && !(snapshot.replication?.replicas || []).length) bump("warn");

      for (const rp of replicaStatuses) {
        const srvMeta = results.find((r) => r.key === rp.key);
        if (srvMeta && srvMeta.role !== "replica") bump("warn"); // seharusnya in_recovery
        const lag = rp.status?.lagSeconds;
        if (lag != null && lag > 120) bump("bad");
        else if (lag != null && lag > 30) bump("warn");
      }
      health = worst;
    }
  }
  snapshot.health = health;

  return snapshot;
}

const app = express();
app.use(express.static(path.join(__dirname, "public")));

app.get("/api/metrics", async (req, res) => {
  try {
    const snap = await collectSnapshot();
    res.json(snap);
  } catch (e) {
    res.status(500).json({ error: e.message });
  }
});

app.get("/api/config", (req, res) => {
  res.json({
    pollIntervalMs: POLL_INTERVAL_MS,
    hasMaster: !!masterCfg,
    replicaCount: replicaDefs.length,
    replicas: replicaDefs.map((r) => ({ key: r.key, label: r.label })),
  });
});

app.listen(PORT, () => {
  console.log(`\n✅ Dashboard Replikasi PostgreSQL berjalan di:  http://localhost:${PORT}`);
  console.log(`   Master : ${masterCfg ? "terkonfigurasi" : "BELUM diisi"}`);
  console.log(`   Replica: ${replicaDefs.length} terkonfigurasi` +
    (replicaDefs.length ? ` (${replicaDefs.map((r) => r.label).join(", ")})` : ""));
  console.log("");
});
