#include <Arduino.h>
#include <WiFi.h>
#include <PubSubClient.h>
#include <ArduinoJson.h>
#include <DHT.h>

// ==================== KONFIGURASI PINS & HARDWARE ====================
#define FLAME_PIN 4         // GPIO 4 (Sisi Kiri): Input Digital DO Flame Sensor (Active LOW)
#define DHTPIN 5            // GPIO 5 (Sisi Kiri): Input Digital DATA Sensor DHT11
#define DHTTYPE DHT11       // Tipe sensor DHT11

#define SPRINKLER_PIN 20    // GPIO 20 (Sisi Kanan): LED 1 Biru (Representasi Sprinkler)
#define EXHAUST_PIN 21      // GPIO 21 (Sisi Kanan): LED 2 Hijau (Representasi Exhaust Fan)
#define BUZZER_PIN 38       // GPIO 38 (Sisi Kanan): Buzzer Aktif Alarm Lokal

// ==================== KONFIGURASI JARINGAN & MQTT ====================
const char* ssid = "s23";
const char* password = "sekseksek";

const char* mqtt_server = "broker.hivemq.com";
const int mqtt_port = 1883;
const char* mqtt_telemetry_topic = "dt/kitchenguard-2026/telemetry";
const char* mqtt_control_topic = "dt/kitchenguard-2026/control";
const char* client_id = "kitchenguard-esp32s3-01";

// ==================== OBJEK & VARIABEL GLOBAL ====================
WiFiClient espClient;
PubSubClient mqttClient(espClient);
DHT dht(DHTPIN, DHTTYPE);

unsigned long lastSensorCheckTime = 0;
unsigned long lastTelemetryTime = 0;
unsigned long lastWiFiConnectAttempt = 0;
unsigned long lastMQTTConnectAttempt = 0;

const unsigned long SENSOR_CHECK_INTERVAL = 250;     // Cek sensor & aktuator tiap 250 ms
const unsigned long TELEMETRY_INTERVAL = 5000;       // Kirim telemetri rutin tiap 5 detik
const unsigned long RECONNECT_INTERVAL = 5000;       // Interval rekoneksi non-blocking

unsigned long seq_num = 1;

// State Sensor & Aktuator
bool flameDetected = false;
bool lastFlameState = false;
float currentTemp = NAN;
float currentHum = NAN;
bool dhtValid = false;

bool sprinklerState = false;
bool exhaustState = false;
bool buzzerState = false;
bool manualOverride = false;
int systemStatusCode = 0; // 0 = AMAN, 1 = WASPADA SUHU, 2 = BAHAYA API

// ==================== TERAPKAN OUTPUT FISIK ====================
void applyActuators() {
  digitalWrite(SPRINKLER_PIN, sprinklerState ? HIGH : LOW);
  digitalWrite(EXHAUST_PIN, exhaustState ? HIGH : LOW);
  digitalWrite(BUZZER_PIN, buzzerState ? HIGH : LOW);
}

// ==================== PUBLIKASI PAYLOAD JSON (SCHEMA v2.0) ====================
void publishTelemetry() {
  if (!mqttClient.connected()) return;

  StaticJsonDocument<768> doc;
  doc["schema_ver"] = "2.0";
  doc["device_id"] = client_id;
  doc["seq_num"] = seq_num++;
  doc["status_code"] = systemStatusCode;
  doc["manual_override"] = manualOverride;

  JsonArray dataArray = doc.createNestedArray("data");

  JsonObject dataFlame = dataArray.createNestedObject();
  dataFlame["sensor"] = "flame_detected";
  dataFlame["value"] = flameDetected ? 1 : 0;
  dataFlame["unit"] = "bool";
  dataFlame["valid"] = true;

  JsonObject dataTemp = dataArray.createNestedObject();
  dataTemp["sensor"] = "dht_temp";
  if (dhtValid) {
    dataTemp["value"] = serialized(String(currentTemp, 2));
  } else {
    dataTemp["value"] = serialized("null");
  }
  dataTemp["unit"] = "C";
  dataTemp["valid"] = dhtValid;

  JsonObject dataHum = dataArray.createNestedObject();
  dataHum["sensor"] = "dht_hum";
  if (dhtValid) {
    dataHum["value"] = serialized(String(currentHum, 2));
  } else {
    dataHum["value"] = serialized("null");
  }
  dataHum["unit"] = "%";
  dataHum["valid"] = dhtValid;

  JsonObject dataSprinkler = dataArray.createNestedObject();
  dataSprinkler["sensor"] = "sprinkler_state";
  dataSprinkler["value"] = sprinklerState ? 1 : 0;
  dataSprinkler["unit"] = "bool";
  dataSprinkler["valid"] = true;

  JsonObject dataExhaust = dataArray.createNestedObject();
  dataExhaust["sensor"] = "exhaust_state";
  dataExhaust["value"] = exhaustState ? 1 : 0;
  dataExhaust["unit"] = "bool";
  dataExhaust["valid"] = true;

  JsonObject dataBuzzer = dataArray.createNestedObject();
  dataBuzzer["sensor"] = "buzzer_state";
  dataBuzzer["value"] = buzzerState ? 1 : 0;
  dataBuzzer["unit"] = "bool";
  dataBuzzer["valid"] = true;

  char jsonBuffer[768];
  serializeJson(doc, jsonBuffer);
  mqttClient.publish(mqtt_telemetry_topic, jsonBuffer);
  Serial.print("[MQTT] Publish: ");
  Serial.println(jsonBuffer);
}

// ==================== CALLBACK PERINTAH KONTROL DARI WEB ====================
void mqttCallback(char* topic, byte* payload, unsigned int length) {
  StaticJsonDocument<256> cmdDoc;
  DeserializationError error = deserializeJson(cmdDoc, payload, length);
  if (error) return;

  const char* mode = cmdDoc["mode"] | "";
  if (strcmp(mode, "AUTO") == 0) {
    manualOverride = false;
    Serial.println("[CTRL] Kembali ke Mode AUTO");
  } else {
    manualOverride = true;
    if (cmdDoc.containsKey("sprinkler")) {
      sprinklerState = cmdDoc["sprinkler"].as<bool>();
    }
    if (cmdDoc.containsKey("exhaust")) {
      exhaustState = cmdDoc["exhaust"].as<bool>();
    }
    if (cmdDoc.containsKey("buzzer")) {
      buzzerState = cmdDoc["buzzer"].as<bool>();
    }
    Serial.println("[CTRL] Manual Override Diterima");
  }

  applyActuators();
  publishTelemetry();
}

// ==================== REKONEKSI NON-BLOCKING ====================
void maintainConnections() {
  unsigned long now = millis();

  if (WiFi.status() != WL_CONNECTED) {
    if (now - lastWiFiConnectAttempt >= RECONNECT_INTERVAL) {
      lastWiFiConnectAttempt = now;
      Serial.println("[WIFI] Menyambung ke WiFi...");
      WiFi.disconnect();
      WiFi.begin(ssid, password);
    }
    return;
  }

  if (!mqttClient.connected()) {
    if (now - lastMQTTConnectAttempt >= RECONNECT_INTERVAL) {
      lastMQTTConnectAttempt = now;
      Serial.print("[MQTT] Menghubungkan ke broker.hivemq.com... ");
      if (mqttClient.connect(client_id)) {
        Serial.println("TERHUBUNG!");
        mqttClient.subscribe(mqtt_control_topic);
        publishTelemetry();
      } else {
        Serial.print("GAGAL, rc=");
        Serial.println(mqttClient.state());
      }
    }
  }
}

// ==================== EVALUASI LOGIKA MITIGASI LOKAL ====================
void evaluateMitigation() {
  // Modul Flame Sensor DO umumnya Active LOW (LOW = api terdeteksi)
  flameDetected = (digitalRead(FLAME_PIN) == LOW);

  if (flameDetected) {
    systemStatusCode = 2; // BAHAYA API
    if (!manualOverride) {
      sprinklerState = true;
      exhaustState = true;
      buzzerState = true;
    }
  } else if (dhtValid && currentTemp >= 40.0) {
    systemStatusCode = 1; // WASPADA SUHU
    if (!manualOverride) {
      sprinklerState = false;
      exhaustState = true;
      buzzerState = false;
    }
  } else {
    systemStatusCode = 0; // AMAN
    if (!manualOverride) {
      sprinklerState = false;
      exhaustState = false;
      buzzerState = false;
    }
  }

  applyActuators();

  // Kirim telemetri seketika jika terjadi perubahan status bahaya api
  if (flameDetected != lastFlameState) {
    lastFlameState = flameDetected;
    publishTelemetry();
  }
}

// ==================== SETUP ====================
void setup() {
  Serial.begin(115200);
  delay(500);
  Serial.println("\n=== KitchenGuard IoT ESP32-S3 Booting ===");

  pinMode(FLAME_PIN, INPUT);
  pinMode(SPRINKLER_PIN, OUTPUT);
  pinMode(EXHAUST_PIN, OUTPUT);
  pinMode(BUZZER_PIN, OUTPUT);

  applyActuators();
  dht.begin();

  WiFi.mode(WIFI_STA);
  WiFi.begin(ssid, password);

  mqttClient.setServer(mqtt_server, mqtt_port);
  mqttClient.setBufferSize(768);
  mqttClient.setCallback(mqttCallback);
}

// ==================== LOOP UTAMA ====================
void loop() {
  maintainConnections();
  if (mqttClient.connected()) {
    mqttClient.loop();
  }

  unsigned long currentMillis = millis();

  // 1. Evaluasi Sensor Api & Aktuator Cepat (250 ms)
  if (currentMillis - lastSensorCheckTime >= SENSOR_CHECK_INTERVAL) {
    lastSensorCheckTime = currentMillis;
    evaluateMitigation();
  }

  // 2. Pembacaan DHT11 & Publikasi Telemetri Periodik (5000 ms)
  if (currentMillis - lastTelemetryTime >= TELEMETRY_INTERVAL) {
    lastTelemetryTime = currentMillis;

    float t = dht.readTemperature();
    float h = dht.readHumidity();
    dhtValid = !(isnan(t) || isnan(h));
    if (dhtValid) {
      currentTemp = t;
      currentHum = h;
    }

    evaluateMitigation();
    publishTelemetry();
  }
}