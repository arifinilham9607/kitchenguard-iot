import React, { useEffect, useRef, useState } from 'react';
import mqtt from 'mqtt';

const API_URL = import.meta.env.VITE_API_URL || 'http://localhost:10000';
const MQTT_WS_URL = import.meta.env.VITE_MQTT_WS_URL || 'wss://broker.hivemq.com:8884/mqtt';
const TELEMETRY_TOPIC = import.meta.env.VITE_MQTT_TELEMETRY_TOPIC || 'dt/kitchenguard-2026/telemetry';
const CONTROL_TOPIC = import.meta.env.VITE_MQTT_CONTROL_TOPIC || 'dt/kitchenguard-2026/control';

export default function App() {
  const [mqttStatus, setMqttStatus] = useState('CONNECTING');
  const [apiStatus, setApiStatus] = useState('LOADING');
  const [lastUpdate, setLastUpdate] = useState('-');
  const [seqNum, setSeqNum] = useState(0);

  // State Sensor & Aktuator
  const [flameDetected, setFlameDetected] = useState(false);
  const [temp, setTemp] = useState(null);
  const [hum, setHum] = useState(null);
  const [dhtValid, setDhtValid] = useState(false);

  const [sprinkler, setSprinkler] = useState(false);
  const [exhaust, setExhaust] = useState(false);
  const [buzzer, setBuzzer] = useState(false);
  const [manualOverride, setManualOverride] = useState(false);

  // Grafik Tren Suhu & Log Kejadian
  const [history, setHistory] = useState([]);
  const [eventLogs, setEventLogs] = useState([]);

  const clientRef = useRef(null);

  const pushEventLog = (msg) => {
    const timeStr = new Date().toLocaleTimeString('id-ID');
    setEventLogs((prev) => [`[${timeStr}] ${msg}`, ...prev.slice(0, 39)]);
  };

  // Parsing Payload Schema v2.0 ke State UI
  const applyTelemetryPayload = (payload, timestampIso = null) => {
    if (!payload || !Array.isArray(payload.data)) return;

    const map = {};
    for (const item of payload.data) {
      map[item.sensor] = item;
    }

    const flameVal = map.flame_detected ? Number(map.flame_detected.value) === 1 : false;
    const tempObj = map.dht_temp;
    const humObj = map.dht_hum;
    const isDhtOk = Boolean(tempObj && tempObj.valid && tempObj.value !== null);

    const parsedTemp = isDhtOk ? Number(tempObj.value) : null;
    const parsedHum = humObj && humObj.valid && humObj.value !== null ? Number(humObj.value) : null;

    const spVal = map.sprinkler_state ? Number(map.sprinkler_state.value) === 1 : false;
    const exVal = map.exhaust_state ? Number(map.exhaust_state.value) === 1 : false;
    const bzVal = map.buzzer_state ? Number(map.buzzer_state.value) === 1 : false;

    setFlameDetected(flameVal);
    setDhtValid(isDhtOk);
    setTemp(parsedTemp);
    setHum(parsedHum);
    setSprinkler(spVal);
    setExhaust(exVal);
    setBuzzer(bzVal);
    setManualOverride(Boolean(payload.manual_override));
    setSeqNum(payload.seq_num || 0);

    const timeLabel = new Date(timestampIso || Date.now()).toLocaleTimeString('id-ID', {
      hour: '2-digit',
      minute: '2-digit',
      second: '2-digit',
    });
    setLastUpdate(timeLabel);

    if (isDhtOk) {
      setHistory((prev) => {
        const next = [...prev, { time: timeLabel, temp: parsedTemp, flame: flameVal }];
        return next.slice(-30);
      });
    }
  };

  // 1. Fetch Data Historis Awal dari Backend Render PostgreSQL
  useEffect(() => {
    let isMounted = true;

    async function fetchHistoricalData() {
      try {
        const res = await fetch(`${API_URL}/api/telemetry?limit=30`);
        if (!res.ok) throw new Error(`HTTP ${res.status}`);
        const json = await res.json();
        if (!isMounted) return;

        setApiStatus('ONLINE');

        if (Array.isArray(json.timeline) && json.timeline.length > 0) {
          const formattedHistory = json.timeline
            .map((entry) => {
              const tObj = entry.sensors?.dht_temp;
              const fObj = entry.sensors?.flame_detected;
              return {
                time: new Date(entry.created_at).toLocaleTimeString('id-ID', {
                  hour: '2-digit',
                  minute: '2-digit',
                  second: '2-digit',
                }),
                temp: tObj && tObj.valid && tObj.value !== null ? Number(tObj.value) : null,
                flame: fObj ? Number(fObj.value) === 1 : false,
              };
            })
            .filter((d) => d.temp !== null);

          setHistory(formattedHistory.slice(-30));

          // Ambil titik terakhir untuk mengisi tampilan awal sebelum pesan MQTT berikutnya tiba
          const lastEntry = json.timeline[json.timeline.length - 1];
          const reconstructedData = Object.entries(lastEntry.sensors || {}).map(([k, v]) => ({
            sensor: k,
            value: v.value,
            unit: v.unit,
            valid: v.valid,
          }));
          applyTelemetryPayload(
            {
              device_id: lastEntry.device_id,
              seq_num: lastEntry.seq_num,
              data: reconstructedData,
            },
            lastEntry.created_at
          );
          pushEventLog(`Histori dimuat dari PostgreSQL (${formattedHistory.length} titik data).`);
        } else {
          pushEventLog('Database terhubung, menunggu paket telemetri pertama dari ESP32-S3.');
        }
      } catch (err) {
        if (!isMounted) return;
        setApiStatus('OFFLINE');
        pushEventLog(`REST API Render belum merespons (${err.message}).`);
      }
    }

    fetchHistoricalData();
    return () => {
      isMounted = false;
    };
  }, []);

  // 2. Koneksi Real-Time MQTT over WebSockets (HiveMQ)
  useEffect(() => {
    const client = mqtt.connect(MQTT_WS_URL, {
      clientId: `kitchenguard-web-${Math.random().toString(16).slice(2, 8)}`,
      clean: true,
      reconnectPeriod: 4000,
    });

    clientRef.current = client;

    client.on('connect', () => {
      setMqttStatus('ONLINE');
      pushEventLog('Terhubung ke MQTT Broker HiveMQ (WebSocket).');
      client.subscribe(TELEMETRY_TOPIC);
    });

    client.on('reconnect', () => {
      setMqttStatus('CONNECTING');
    });

    client.on('close', () => {
      setMqttStatus('OFFLINE');
    });

    client.on('message', (topic, message) => {
      if (topic !== TELEMETRY_TOPIC) return;
      try {
        const payload = JSON.parse(message.toString());
        applyTelemetryPayload(payload);

        const flameObj = payload.data?.find((d) => d.sensor === 'flame_detected');
        if (flameObj && Number(flameObj.value) === 1) {
          pushEventLog(`BAHAYA API TERDETEKSI (Seq #${payload.seq_num}) — Mitigasi Aktif!`);
        }
      } catch (_) {
        // Abaikan pesan non-JSON
      }
    });

    return () => {
      client.end(true);
    };
  }, []);

  // 3. Publish Perintah Kontrol Manual ke Topik dt/kitchenguard-2026/control
  const sendControlCommand = (nextSprinkler, nextExhaust, nextBuzzer, mode = 'MANUAL') => {
    const payload =
      mode === 'AUTO'
        ? { mode: 'AUTO' }
        : {
            mode: 'MANUAL',
            sprinkler: nextSprinkler,
            exhaust: nextExhaust,
            buzzer: nextBuzzer,
          };

    if (clientRef.current && clientRef.current.connected) {
      clientRef.current.publish(CONTROL_TOPIC, JSON.stringify(payload));
      pushEventLog(
        mode === 'AUTO'
          ? 'MODE AUTO: Kendali dikembalikan ke logika sensor ESP32-S3.'
          : `OVERRIDE: Sprinkler=${nextSprinkler ? 'ON' : 'OFF'}, Exhaust=${nextExhaust ? 'ON' : 'OFF'}, Buzzer=${nextBuzzer ? 'ON' : 'OFF'}`
      );
    } else {
      pushEventLog('GAGAL: Koneksi WebSocket MQTT sedang terputus.');
    }
  };

  const handleToggleSprinkler = () => {
    const next = !sprinkler;
    setSprinkler(next);
    setManualOverride(true);
    sendControlCommand(next, exhaust, buzzer, 'MANUAL');
  };

  const handleToggleExhaust = () => {
    const next = !exhaust;
    setExhaust(next);
    setManualOverride(true);
    sendControlCommand(sprinkler, next, buzzer, 'MANUAL');
  };

  const handleResetBuzzer = () => {
    const next = !buzzer;
    setBuzzer(next);
    setManualOverride(true);
    sendControlCommand(sprinkler, exhaust, next, 'MANUAL');
  };

  const handleReturnAuto = () => {
    setManualOverride(false);
    sendControlCommand(sprinkler, exhaust, buzzer, 'AUTO');
  };

  // Penentuan Status Keamanan 3 Tingkat
  let bannerClass = 'status-banner safe';
  let bannerTitle = 'STATUS: DAPUR AMAN';
  let bannerDesc = 'Tidak ada titik api & suhu ruangan normal';

  if (flameDetected) {
    bannerClass = 'status-banner danger';
    bannerTitle = 'BAHAYA: API TERDETEKSI!';
    bannerDesc = 'Alarm Buzzer, Sprinkler (Biru) & Exhaust Fan (Hijau) Aktif!';
  } else if (dhtValid && temp !== null && temp >= 40.0) {
    bannerClass = 'status-banner warning';
    bannerTitle = 'WASPADA: SUHU DAPUR TINGGI!';
    bannerDesc = 'Suhu >= 40.0°C — Exhaust Fan (Hijau) aktif untuk sirkulasi panas';
  }

  // Kalkulasi Koordinat Grafik Tren Suhu SVG
  const renderTempChart = () => {
    if (history.length < 2) {
      return <div className="chart-empty">Menunggu minimal 2 titik data suhu untuk menampilkan grafik tren...</div>;
    }

    const w = 520;
    const h = 150;
    const padX = 28;
    const padY = 20;

    const temps = history.map((d) => d.temp);
    const minT = Math.min(20, Math.floor(Math.min(...temps) - 2));
    const maxT = Math.max(50, Math.ceil(Math.max(...temps) + 2));

    const points = history.map((d, idx) => {
      const x = padX + (idx / (history.length - 1)) * (w - padX * 2);
      const y = h - padY - ((d.temp - minT) / (maxT - minT || 1)) * (h - padY * 2);
      return { x, y, ...d };
    });

    const polylinePoints = points.map((p) => `${p.x.toFixed(1)},${p.y.toFixed(1)}`).join(' ');
    const thresholdY = h - padY - ((40 - minT) / (maxT - minT || 1)) * (h - padY * 2);

    return (
      <svg viewBox={`0 0 ${w} ${h}`} className="temp-svg">
        {/* Garis Ambang Batas Waspada 40°C */}
        {thresholdY >= padY && thresholdY <= h - padY && (
          <>
            <line
              x1={padX}
              y1={thresholdY}
              x2={w - padX}
              y2={thresholdY}
              stroke="#ea580c"
              strokeWidth="1.2"
              strokeDasharray="4 4"
            />
            <text x={w - padX} y={thresholdY - 4} fontSize="9" fill="#ea580c" textAnchor="end">
              Batas Waspada 40°C
            </text>
          </>
        )}

        {/* Kurva Suhu */}
        <polyline fill="none" stroke="#0284c7" strokeWidth="2.5" points={polylinePoints} />

        {/* Titik Data */}
        {points.map((p, i) => (
          <circle
            key={i}
            cx={p.x}
            cy={p.y}
            r={p.flame ? 4.5 : 3}
            fill={p.flame ? '#dc2626' : '#0284c7'}
          />
        ))}
      </svg>
    );
  };

  return (
    <div className="page-shell">
      {/* HEADER UTAMA */}
      <header className="topbar">
        <div className="brand-left">
          <span className="tag-topic">SMART HOME IoT</span>
          <div>
            <h1>KitchenGuard IoT</h1>
            <p>Sistem Deteksi Dini Kebakaran &amp; Mitigasi Otomatis Dapur (ESP32-S3)</p>
          </div>
        </div>

        <div className="brand-right">
          <div className="identity-box">
            <strong>Muhammad Arifin Ilham — NRP: 2042241007</strong>
            <span>Departemen Teknik Instrumentasi — ITS</span>
          </div>

          <div className="badges-col">
            <span className={`conn-badge ${mqttStatus === 'ONLINE' ? 'ok' : 'err'}`}>
              MQTT WS: {mqttStatus}
            </span>
            <span className={`conn-badge ${apiStatus === 'ONLINE' ? 'ok' : 'err'}`}>
              RENDER DB: {apiStatus}
            </span>
          </div>
        </div>
      </header>

      {/* KONTEN UTAMA 3 KOLOM */}
      <main className="grid-layout">
        {/* KOLOM 1: MONITORING & KONTROL AKTUATOR */}
        <section className="card primary-card">
          <div className={bannerClass}>
            <div className="banner-title">{bannerTitle}</div>
            <div className="banner-desc">{bannerDesc}</div>
          </div>

          <div className="meta-strip">
            <span>Seq: #{seqNum}</span>
            <span>Mode: {manualOverride ? 'MANUAL OVERRIDE' : 'OTOMATIS (SENSOR)'}</span>
            <span>Update: {lastUpdate}</span>
          </div>

          <div className="section-heading">Monitoring Sensor (Perception Layer)</div>
          <div className="sensor-cards">
            <div className="sensor-item">
              <span className="s-label">Suhu &amp; Kelembaban (DHT11)</span>
              <span className="s-pin">Input Digital — GPIO 5</span>
              <div className={`s-value ${dhtValid && temp >= 40 ? 'warn' : 'sky'}`}>
                {dhtValid && temp !== null ? `${temp.toFixed(1)} °C` : '-- °C'}
              </div>
              <span className="s-sub">
                {dhtValid && hum !== null ? `Kelembaban: ${hum.toFixed(0)}% RH` : 'Menunggu data sensor'}
              </span>
            </div>

            <div className="sensor-item">
              <span className="s-label">Flame Sensor (IR YG1006)</span>
              <span className="s-pin">Input Digital DO — GPIO 4</span>
              <div className={`s-value ${flameDetected ? 'danger' : 'safe'}`}>
                {flameDetected ? 'API TERDETEKSI!' : 'AMAN (0)'}
              </div>
              <span className="s-sub">
                {flameDetected ? 'Logika DO: LOW (Bahaya)' : 'Logika DO: HIGH (Normal)'}
              </span>
            </div>
          </div>

          <div className="section-heading-row">
            <span className="section-heading">Kontrol Aktuator (Override Jarak Jauh)</span>
            {manualOverride && (
              <button className="btn-auto" onClick={handleReturnAuto}>
                Kembalikan Mode AUTO
              </button>
            )}
          </div>

          <div className="actuator-stack">
            <div className={`act-card blue ${sprinkler ? 'on' : ''}`}>
              <div className="act-left">
                <span className="led-dot blue"></span>
                <div>
                  <div className="act-name">Sprinkler (LED 1 Biru)</div>
                  <div className="act-pin">GPIO 20 — Pemadam Api</div>
                </div>
              </div>
              <button className="btn-switch blue" onClick={handleToggleSprinkler}>
                {sprinkler ? 'ON' : 'OFF'}
              </button>
            </div>

            <div className={`act-card green ${exhaust ? 'on' : ''}`}>
              <div className="act-left">
                <span className="led-dot green"></span>
                <div>
                  <div className="act-name">Exhaust Fan (LED 2 Hijau)</div>
                  <div className="act-pin">GPIO 21 — Ventilasi Asap</div>
                </div>
              </div>
              <button className="btn-switch green" onClick={handleToggleExhaust}>
                {exhaust ? 'ON' : 'OFF'}
              </button>
            </div>

            <button className={`btn-buzzer ${buzzer ? 'on' : ''}`} onClick={handleResetBuzzer}>
              {buzzer
                ? 'BUZZER AKTIF (GPIO 38) — TEKAN UNTUK MATIKAN'
                : 'Buzzer Alarm: Standby (GPIO 38) — Tekan untuk Uji'}
            </button>
          </div>
        </section>

        {/* KOLOM 2: GRAFIK HISTORIS POSTGRESQL & ARSITEKTUR */}
        <section className="col-flex">
          <div className="card">
            <div className="card-top-row">
              <h3>Tren Suhu Dapur (PostgreSQL + Real-Time)</h3>
              <a
                className="btn-export"
                href={`${API_URL}/api/telemetry/export`}
                target="_blank"
                rel="noreferrer"
              >
                Unduh CSV
              </a>
            </div>
            <p className="card-note">
              Data awal dimuat dari Render PostgreSQL dan diperbarui langsung melalui HiveMQ WebSocket.
            </p>
            {renderTempChart()}
          </div>

          <div className="card flex-grow">
            <h3>Arsitektur End-to-End 4 Layer IoT</h3>
            <div className="arch-grid">
              <div className="arch-box orange">
                <strong>1. Perception Layer</strong>
                <span>ESP32-S3, Flame Sensor DO (GPIO 4), DHT11 (GPIO 5), LED Biru (20), LED Hijau (21), Buzzer (38).</span>
              </div>
              <div className="arch-box blue">
                <strong>2. Network Layer</strong>
                <span>WiFi 2.4 GHz + MQTT dua arah (TCP 1883 &amp; WebSocket 8884) via broker.hivemq.com.</span>
              </div>
              <div className="arch-box purple">
                <strong>3. Processing Layer</strong>
                <span>Logika lokal ESP32-S3 + Backend Node.js Express di Render &amp; Render PostgreSQL.</span>
              </div>
              <div className="arch-box green">
                <strong>4. Application Layer</strong>
                <span>Dashboard React di Vercel dengan grafik historis &amp; kontrol manual jarak jauh.</span>
              </div>
            </div>
          </div>
        </section>

        {/* KOLOM 3: TABEL PINOUT & LOG KEJADIAN */}
        <section className="col-flex">
          <div className="card">
            <h3>Konfigurasi Pinout ESP32-S3</h3>
            <table className="pin-tbl">
              <thead>
                <tr>
                  <th>Komponen</th>
                  <th>Arah</th>
                  <th>Pin</th>
                </tr>
              </thead>
              <tbody>
                <tr>
                  <td>Flame Sensor (DO)</td>
                  <td>Input Digital</td>
                  <td><code>GPIO 4</code></td>
                </tr>
                <tr>
                  <td>Sensor DHT11 (DATA)</td>
                  <td>Input Digital</td>
                  <td><code>GPIO 5</code></td>
                </tr>
                <tr>
                  <td>LED 1 Biru (Sprinkler)</td>
                  <td>Output Aktuator</td>
                  <td><code>GPIO 20</code></td>
                </tr>
                <tr>
                  <td>LED 2 Hijau (Exhaust)</td>
                  <td>Output Aktuator</td>
                  <td><code>GPIO 21</code></td>
                </tr>
                <tr>
                  <td>Buzzer Aktif 3.3V</td>
                  <td>Output Alarm</td>
                  <td><code>GPIO 38</code></td>
                </tr>
              </tbody>
            </table>
          </div>

          <div className="card flex-grow log-wrapper">
            <h3>Log Telemetri &amp; Mitigasi Sistem</h3>
            <div className="terminal-log">
              {eventLogs.length === 0 ? (
                <div>Menunggu aktivitas sistem...</div>
              ) : (
                eventLogs.map((line, idx) => <div key={idx}>{line}</div>)
              )}
            </div>
          </div>
        </section>
      </main>
    </div>
  );
}