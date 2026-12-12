import express from 'express';
import cors from 'cors';
import mqtt from 'mqtt';
import pg from 'pg';
import dotenv from 'dotenv';

dotenv.config();

const { Pool } = pg;
const app = express();
const PORT = process.env.PORT || 10000;

const MQTT_BROKER = process.env.MQTT_BROKER || 'mqtt://broker.hivemq.com:1883';
const MQTT_TELEMETRY_TOPIC = process.env.MQTT_TELEMETRY_TOPIC || 'dt/kitchenguard-2026/telemetry';
const MQTT_CONTROL_TOPIC = process.env.MQTT_CONTROL_TOPIC || 'dt/kitchenguard-2026/control';

app.use(cors());
app.use(express.json());

// ==================== KONFIGURASI POSTGRESQL (RENDER) ====================
// Mendukung Internal Database URL (non-SSL) maupun External Database URL (SSL)
const useSSL = Boolean(
  process.env.DATABASE_URL && process.env.DATABASE_URL.includes('render.com')
);

const pool = new Pool({
  connectionString: process.env.DATABASE_URL,
  ssl: useSSL ? { rejectUnauthorized: false } : false,
});

async function initDatabase() {
  const createTableSQL = `
    CREATE TABLE IF NOT EXISTS telemetry_logs (
      id SERIAL PRIMARY KEY,
      device_id VARCHAR(50) NOT NULL,
      seq_num BIGINT NOT NULL,
      sensor VARCHAR(50) NOT NULL,
      value DOUBLE PRECISION,
      unit VARCHAR(20),
      valid BOOLEAN DEFAULT TRUE,
      created_at TIMESTAMPTZ DEFAULT NOW()
    );
    CREATE INDEX IF NOT EXISTS idx_telemetry_device_time
      ON telemetry_logs (device_id, created_at DESC);
  `;
  try {
    await pool.query(createTableSQL);
    console.log('[DB] Tabel telemetry_logs siap digunakan.');
  } catch (err) {
    console.error('[DB] Gagal inisialisasi tabel:', err.message);
  }
}

// ==================== KONEKSI MQTT SUBSCRIBER ====================
let mqttConnected = false;
let lastPayloadCache = null;

const mqttClient = mqtt.connect(MQTT_BROKER, {
  clientId: `kitchenguard-render-worker-${Math.random().toString(16).slice(2, 8)}`,
  clean: true,
  reconnectPeriod: 5000,
});

mqttClient.on('connect', () => {
  mqttConnected = true;
  console.log(`[MQTT] Terhubung ke broker ${MQTT_BROKER}`);
  mqttClient.subscribe(MQTT_TELEMETRY_TOPIC, { qos: 0 }, (err) => {
    if (err) {
      console.error('[MQTT] Gagal subscribe:', err.message);
    } else {
      console.log(`[MQTT] Berhasil subscribe topik: ${MQTT_TELEMETRY_TOPIC}`);
    }
  });
});

mqttClient.on('close', () => {
  mqttConnected = false;
  console.warn('[MQTT] Koneksi terputus, mencoba menyambung ulang...');
});

mqttClient.on('error', (err) => {
  console.error('[MQTT] Error:', err.message);
});

// Ingesti & Simpan Payload JSON Schema v2.0 ke PostgreSQL
mqttClient.on('message', async (topic, messageBuffer) => {
  if (topic !== MQTT_TELEMETRY_TOPIC) return;

  try {
    const payload = JSON.parse(messageBuffer.toString());

    // Validasi kontrak JSON Schema v2.0
    if (
      !payload ||
      typeof payload.device_id !== 'string' ||
      typeof payload.seq_num !== 'number' ||
      !Array.isArray(payload.data)
    ) {
      console.warn('[MQTT] Payload tidak sesuai kontrak Schema v2.0, diabaikan.');
      return;
    }

    lastPayloadCache = {
      ...payload,
      received_at: new Date().toISOString(),
    };

    const client = await pool.connect();
    try {
      await client.query('BEGIN');
      const insertSQL = `
        INSERT INTO telemetry_logs (device_id, seq_num, sensor, value, unit, valid)
        VALUES ($1, $2, $3, $4, $5, $6)
      `;

      for (const item of payload.data) {
        if (!item || typeof item.sensor !== 'string') continue;
        const numericValue =
          item.value === null || item.value === undefined || Number.isNaN(Number(item.value))
            ? null
            : Number(item.value);
        const isValid = typeof item.valid === 'boolean' ? item.valid : numericValue !== null;

        await client.query(insertSQL, [
          payload.device_id,
          payload.seq_num,
          item.sensor,
          numericValue,
          item.unit || '',
          isValid,
        ]);
      }

      await client.query('COMMIT');
    } catch (dbErr) {
      await client.query('ROLLBACK');
      console.error('[DB] Gagal menyimpan telemetri:', dbErr.message);
    } finally {
      client.release();
    }
  } catch (parseErr) {
    console.error('[MQTT] Format JSON tidak valid:', parseErr.message);
  }
});

// ==================== REST API ENDPOINTS ====================

// 1. Endpoint Keep-Alive untuk cron-job.org
app.get('/health', async (req, res) => {
  let dbOk = false;
  try {
    await pool.query('SELECT 1');
    dbOk = true;
  } catch (_) {
    dbOk = false;
  }

  res.status(200).json({
    status: 'ok',
    service: 'KitchenGuard IoT Backend',
    mqtt_connected: mqttConnected,
    database_connected: dbOk,
    uptime_seconds: Math.floor(process.uptime()),
    timestamp: new Date().toISOString(),
  });
});

// 2. Ambil Data Historis Terbaru untuk Grafik & Log di Frontend
app.get('/api/telemetry', async (req, res) => {
  const limit = Math.min(Math.max(parseInt(req.query.limit || '120', 10), 1), 1000);
  const deviceId = req.query.device_id || 'kitchenguard-esp32s3-01';

  try {
    const result = await pool.query(
      `
      SELECT id, device_id, seq_num, sensor, value, unit, valid, created_at
      FROM telemetry_logs
      WHERE device_id = $1
      ORDER BY created_at DESC, id DESC
      LIMIT $2
      `,
      [deviceId, limit * 6]
    );

    // Kelompokkan baris per seq_num agar mudah dirender sebagai grafik & tabel kejadian
    const groupedMap = new Map();
    for (const row of result.rows) {
      const key = `${row.device_id}_${row.seq_num}`;
      if (!groupedMap.has(key)) {
        groupedMap.set(key, {
          device_id: row.device_id,
          seq_num: Number(row.seq_num),
          created_at: row.created_at,
          sensors: {},
        });
      }
      groupedMap.get(key).sensors[row.sensor] = {
        value: row.value,
        unit: row.unit,
        valid: row.valid,
      };
    }

    const timeline = Array.from(groupedMap.values())
      .slice(0, limit)
      .reverse();

    res.json({
      device_id: deviceId,
      count: timeline.length,
      latest: lastPayloadCache,
      timeline,
      raw_rows: result.rows,
    });
  } catch (err) {
    console.error('[API] Error GET /api/telemetry:', err.message);
    res.status(500).json({ error: 'Gagal mengambil data telemetri dari database.' });
  }
});

// 3. Relay Perintah Kontrol Manual via REST API (Opsional)
app.post('/api/control', (req, res) => {
  if (!mqttConnected) {
    return res.status(503).json({ error: 'Broker MQTT belum terhubung.' });
  }

  const commandPayload = JSON.stringify(req.body);
  mqttClient.publish(MQTT_CONTROL_TOPIC, commandPayload, { qos: 0 }, (err) => {
    if (err) {
      return res.status(500).json({ error: 'Gagal mengirim perintah ke MQTT.' });
    }
    res.json({
      status: 'published',
      topic: MQTT_CONTROL_TOPIC,
      payload: req.body,
    });
  });
});

// 4. Export Log Data ke File CSV
app.get('/api/telemetry/export', async (req, res) => {
  try {
    const result = await pool.query(`
      SELECT id, device_id, seq_num, sensor, value, unit, valid, created_at
      FROM telemetry_logs
      ORDER BY created_at DESC
      LIMIT 2000
    `);

    const header = 'id,device_id,seq_num,sensor,value,unit,valid,created_at\n';
    const csvRows = result.rows
      .map(
        (r) =>
          `${r.id},${r.device_id},${r.seq_num},${r.sensor},${r.value ?? ''},${r.unit},${r.valid},${new Date(
            r.created_at
          ).toISOString()}`
      )
      .join('\n');

    res.setHeader('Content-Type', 'text/csv');
    res.setHeader('Content-Disposition', 'attachment; filename="kitchenguard_telemetry.csv"');
    res.send(header + csvRows);
  } catch (err) {
    res.status(500).json({ error: 'Gagal mengekspor data CSV.' });
  }
});

// Jalankan Server
initDatabase().then(() => {
  app.listen(PORT, () => {
    console.log(`[SERVER] KitchenGuard Backend aktif di port ${PORT}`);
  });
});