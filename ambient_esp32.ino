/*
  AmbientScore — ESP32 acquisition node (Phase 2)

  Responsibilities:
    - capture 6 s of audio at 16 kHz, mono, signed 16-bit PCM from INMP441
    - read DHT22 (temperature/humidity) and MQ-135 raw ADC
    - publish an audio manifest, 47 binary chunks, and a sensor reading over MQTT

  It does NOT preprocess audio, extract features, or run any model.
  All inference happens on the laptop backend.

  Board: ESP32 DevKit V1 (ESP32-WROOM-32, no PSRAM)
  Core : Arduino-ESP32 3.x/4.x with ESP_I2S.h

  Wiring:
    INMP441 BCLK -> GPIO32, WS -> GPIO25, SD -> GPIO33, L/R -> GND
    DHT22 DATA   -> GPIO4
    MQ-135 AO    -> GPIO34 (max 3.3 V)
*/

#include <Arduino.h>
#include <WiFi.h>
#include <MQTT.h>
#include <DHT.h>
#include <ESP_I2S.h>
#include <ArduinoJson.h>
#include <math.h>
#include <time.h>
#include <freertos/FreeRTOS.h>
#include <freertos/queue.h>
#include <freertos/task.h>

#if __has_include("config.h")
#include "config.h"
#else
#include "config.example.h"
#warning "config.h not found - using config.example.h placeholders"
#endif

#ifndef CONTROL_QOS
#define CONTROL_QOS 1
#endif
#ifndef CHUNK_QOS
#define CHUNK_QOS 0
#endif

// ---------------- Hardware ----------------
static constexpr int PIN_DHT = 4;
static constexpr int DHT_TYPE = DHT22;
static constexpr int PIN_MQ135 = 34;
static constexpr int PIN_I2S_BCLK = 32;
static constexpr int PIN_I2S_WS = 25;
static constexpr int PIN_I2S_DIN = 33;

// ---------------- Audio contract ----------------
static constexpr int SAMPLE_RATE = 16000;
static constexpr int AUDIO_SECONDS = 6;
static constexpr int TOTAL_SAMPLES = SAMPLE_RATE * AUDIO_SECONDS; // 96,000
static constexpr int TOTAL_BYTES = TOTAL_SAMPLES * 2;             // 192,000
static constexpr int CHUNK_BYTES = 4096;
static constexpr int TOTAL_CHUNKS = (TOTAL_BYTES + CHUNK_BYTES - 1) / CHUNK_BYTES; // 47
static constexpr int PCM_BLOCK_SAMPLES = 256;

static const char *FIRMWARE_VERSION = "ambient-esp32/0.2.0";

// ---------------- Objects ----------------
DHT dht(PIN_DHT, DHT_TYPE);
I2SClass I2S;
WiFiClient net;
MQTTClient mqtt(256, 1024);

// Capture runs on the loop task (core 1); MQTT publishing runs on a separate
// core-0 task so a slow WAN publish cannot stall I2S reads. 16 x 4 KB gives
// about 1.5 s of buffered audio (public HiveMQ has shown ~400 ms stalls).
static constexpr int CHUNK_QUEUE_LEN = 16;
static QueueHandle_t chunkQueue = nullptr;
static volatile bool publisherDone = false;
static volatile bool publisherError = false;
static uint8_t publisherBuffer[CHUNK_BYTES];

// ---------------- Session state ----------------
static char topicManifest[96];
static char topicSensor[96];
static char topicStatus[96];
static char sessionId[80];
static uint32_t sessionCounter = 0;

struct SensorReading {
    bool dhtOk = false;
    float temperatureC = NAN;
    float humidityPct = NAN;
    int mq135Raw = 0;
};

// ---------------- Time ----------------
static bool syncTime() {
    configTime(0, 0, NTP_SERVER_1, NTP_SERVER_2); // UTC
    for (int i = 0; i < 20; ++i) {
        if (time(nullptr) > 1700000000) return true;
        delay(500);
    }
    return false;
}

static bool formatUtcNow(char *out, size_t outSize) {
    time_t now = time(nullptr);
    if (now < 1700000000) return false;
    struct tm tmUtc;
    gmtime_r(&now, &tmUtc);
    strftime(out, outSize, "%Y-%m-%dT%H:%M:%SZ", &tmUtc);
    return true;
}

// ---------------- Wi-Fi / MQTT ----------------
static const char *wifiStatusText(wl_status_t status) {
    switch (status) {
        case WL_IDLE_STATUS: return "IDLE";
        case WL_NO_SSID_AVAIL: return "NO_SSID_AVAIL (2.4 GHz not found / hidden)";
        case WL_SCAN_COMPLETED: return "SCAN_COMPLETED";
        case WL_CONNECTED: return "CONNECTED";
        case WL_CONNECT_FAILED: return "CONNECT_FAILED (wrong password?)";
        case WL_CONNECTION_LOST: return "CONNECTION_LOST";
        case WL_DISCONNECTED: return "DISCONNECTED (rejected/timeout)";
        default: return "UNKNOWN";
    }
}

static const char *wifiAuthText(uint8_t auth) {
    switch (auth) {
        case WIFI_AUTH_OPEN: return "OPEN";
        case WIFI_AUTH_WEP: return "WEP";
        case WIFI_AUTH_WPA_PSK: return "WPA_PSK";
        case WIFI_AUTH_WPA2_PSK: return "WPA2_PSK";
        case WIFI_AUTH_WPA_WPA2_PSK: return "WPA_WPA2_PSK";
        case WIFI_AUTH_WPA2_ENTERPRISE: return "WPA2_ENTERPRISE (unsupported)";
#ifdef WIFI_AUTH_WPA3_PSK
        case WIFI_AUTH_WPA3_PSK: return "WPA3_PSK";
        case WIFI_AUTH_WPA2_WPA3_PSK: return "WPA2_WPA3_PSK";
#endif
        default: return "OTHER";
    }
}

static void scanWifiOnce() {
    Serial.println("WiFi scan (ESP32 sees 2.4 GHz only):");
    int count = WiFi.scanNetworks(false, true);
    if (count <= 0) {
        Serial.println("  no networks found");
        return;
    }
    for (int i = 0; i < count; ++i) {
        Serial.printf("  %2d: %-32s RSSI=%4ld ch=%2ld auth=%s\n",
                      i + 1, WiFi.SSID(i).c_str(), (long)WiFi.RSSI(i),
                      (long)WiFi.channel(i), wifiAuthText(WiFi.encryptionType(i)));
    }
    WiFi.scanDelete();
}

static bool ensureWiFi(uint32_t timeoutMs) {
    if (WiFi.status() == WL_CONNECTED) return true;

    Serial.printf("WiFi: connecting to \"%s\" (password length %u)\n",
                  WIFI_SSID, (unsigned)strlen(WIFI_PASSWORD));
    WiFi.disconnect();
    WiFi.begin(WIFI_SSID, WIFI_PASSWORD);

    uint32_t start = millis();
    while (WiFi.status() != WL_CONNECTED && (millis() - start) < timeoutMs) {
        delay(250);
        Serial.print('.');
    }
    Serial.println();

    if (WiFi.status() != WL_CONNECTED) {
        Serial.printf("ERROR: WiFi failed, status=%d (%s)\n",
                      (int)WiFi.status(), wifiStatusText(WiFi.status()));
        static bool scanned = false;
        if (!scanned) {
            scanned = true;
            scanWifiOnce();
        }
        return false;
    }

    WiFi.setSleep(false); // lower latency while streaming audio
    Serial.printf("WiFi: connected, IP=%s RSSI=%d dBm\n",
                  WiFi.localIP().toString().c_str(), WiFi.RSSI());
    return true;
}

static void publishStatus(const char *state) {
    JsonDocument doc;
    doc["state"] = state;
    doc["device_id"] = DEVICE_ID;
    doc["version"] = FIRMWARE_VERSION;
    doc["ip"] = WiFi.localIP().toString();
    doc["rssi_dbm"] = WiFi.RSSI();
    doc["uptime_ms"] = (uint32_t)millis();
    doc["free_heap"] = (uint32_t)ESP.getFreeHeap();
    if (sessionId[0] != '\0') doc["last_session_id"] = sessionId;

    char payload[384];
    size_t length = serializeJson(doc, payload, sizeof(payload));
    if (mqtt.connected()) {
        mqtt.publish(topicStatus, payload, (int)length, true, CONTROL_QOS);
    }
}

static uint32_t mqttBackoffMs = 2000;
static uint32_t mqttNextAttemptMs = 0;

static bool ensureMqtt() {
    if (mqtt.connected()) {
        return mqtt.loop();
    }

    if (millis() < mqttNextAttemptMs) {
        return false;
    }

    Serial.printf("MQTT: connecting to %s:%d\n", MQTT_HOST, (int)MQTT_PORT);
    bool ok;
    if (strlen(MQTT_USERNAME) > 0) {
        ok = mqtt.connect(DEVICE_ID, MQTT_USERNAME, MQTT_PASSWORD);
    } else {
        ok = mqtt.connect(DEVICE_ID);
    }

    if (!ok) {
        Serial.printf("ERROR: MQTT connect failed (err=%d rc=%d); retry in %lu ms\n",
                      (int)mqtt.lastError(), (int)mqtt.returnCode(),
                      (unsigned long)mqttBackoffMs);

        // One-shot network diagnostics: is this a captive portal / blocked port?
        static bool diagnosticsDone = false;
        if (!diagnosticsDone) {
            diagnosticsDone = true;
            Serial.printf("  IP=%s gateway=%s dns=%s\n",
                          WiFi.localIP().toString().c_str(),
                          WiFi.gatewayIP().toString().c_str(),
                          WiFi.dnsIP().toString().c_str());

            IPAddress brokerIp;
            bool dnsOk = WiFi.hostByName(MQTT_HOST, brokerIp);
            Serial.printf("  DNS %s -> %s\n", MQTT_HOST,
                          dnsOk ? brokerIp.toString().c_str() : "FAILED");

            WiFiClient tcpProbe;
            bool tcpOk = tcpProbe.connect(MQTT_HOST, MQTT_PORT, 3000);
            Serial.printf("  TCP %s:%d -> %s\n", MQTT_HOST, (int)MQTT_PORT,
                          tcpOk ? "OK" : "FAILED (blocked/portal/no internet)");
            tcpProbe.stop();
        }

        mqttNextAttemptMs = millis() + mqttBackoffMs;
        mqttBackoffMs *= 2;
        if (mqttBackoffMs > 30000) mqttBackoffMs = 30000;
        return false;
    }

    Serial.println("MQTT: connected");
    // Avoid Nagle + delayed-ACK stalls (~400 ms every other 4 KB publish).
    net.setNoDelay(true);
    mqttBackoffMs = 2000;
    mqttNextAttemptMs = 0;
    publishStatus("online");
    return true;
}

// ---------------- Sensors ----------------
static SensorReading readSensors() {
    SensorReading reading;

    for (int attempt = 1; attempt <= 2; ++attempt) {
        reading.temperatureC = dht.readTemperature();
        reading.humidityPct = dht.readHumidity();
        if (!isnan(reading.temperatureC) && !isnan(reading.humidityPct)) {
            reading.dhtOk = true;
            break;
        }
        Serial.printf("DHT22 read failed (attempt %d/2)\n", attempt);
        if (attempt < 2) delay(2000); // DHT22 minimum sampling interval
    }

    reading.mq135Raw = analogRead(PIN_MQ135);
    return reading;
}

static void publishSensor(const SensorReading &reading, bool hasTime,
                          const char *timestamp) {
    JsonDocument doc;
    doc["device_id"] = DEVICE_ID;
    doc["session_id"] = sessionId;
    doc["uptime_ms"] = (uint32_t)millis();
    if (hasTime) {
        doc["timestamp"] = timestamp;
    } else {
        doc["timestamp"] = nullptr;
    }

    if (reading.dhtOk) {
        doc["temperature_c"] = reading.temperatureC;
        doc["humidity_pct"] = reading.humidityPct;
    } else {
        // Do not substitute zero for a failed sensor.
        doc["temperature_c"] = nullptr;
        doc["humidity_pct"] = nullptr;
    }
    doc["mq135_adc_raw"] = reading.mq135Raw;

    char payload[384];
    size_t length = serializeJson(doc, payload, sizeof(payload));
    bool ok = mqtt.publish(topicSensor, payload, (int)length, false, CONTROL_QOS);

    Serial.printf("Sensor publish: %s", ok ? "ok" : "FAILED");
    if (reading.dhtOk) {
        Serial.printf(" (temp=%.2f hum=%.2f)", reading.temperatureC,
                      reading.humidityPct);
    } else {
        Serial.print(" (temp=null hum=null)");
    }
    Serial.printf(" mq135=%d\n", reading.mq135Raw);
}

// ---------------- Audio session ----------------
static void makeSessionId() {
    char stamp[16];
    time_t now = time(nullptr);
    if (now > 1700000000) {
        snprintf(stamp, sizeof(stamp), "%lu", (unsigned long)now);
    } else {
        snprintf(stamp, sizeof(stamp), "%lu", (unsigned long)(millis() / 1000));
    }

    // MAC suffix keeps session IDs unique across reboots even without NTP.
    uint64_t mac = ESP.getEfuseMac();
    ++sessionCounter;
    snprintf(sessionId, sizeof(sessionId), "%s-%s-%u-%04X",
             DEVICE_ID, stamp, (unsigned)sessionCounter,
             (unsigned)(mac & 0xFFFF));
}

static bool publishManifest(bool hasTime, const char *timestamp) {
    JsonDocument doc;
    doc["device_id"] = DEVICE_ID;
    doc["session_id"] = sessionId;
    doc["firmware"] = FIRMWARE_VERSION;
    doc["uptime_ms"] = (uint32_t)millis();
    if (hasTime) {
        doc["timestamp"] = timestamp;
    } else {
        doc["timestamp"] = nullptr;
    }
    doc["sample_rate"] = SAMPLE_RATE;
    doc["channels"] = 1;
    doc["format"] = "pcm_s16le";
    doc["total_samples"] = TOTAL_SAMPLES;
    doc["total_bytes"] = TOTAL_BYTES;
    doc["chunk_size"] = CHUNK_BYTES;
    doc["total_chunks"] = TOTAL_CHUNKS;

    char payload[512];
    size_t length = serializeJson(doc, payload, sizeof(payload));
    bool ok = mqtt.publish(topicManifest, payload, (int)length, false, CONTROL_QOS);
    Serial.printf("Manifest publish: %s (%u bytes JSON)\n",
                  ok ? "ok" : "FAILED", (unsigned)length);
    return ok;
}

static bool publishChunk(const uint8_t *data, size_t length, uint32_t index,
                         uint32_t &bytesPublished) {
    char topic[160];
    snprintf(topic, sizeof(topic), "%s/audio/chunk/%s/%lu",
             MQTT_TOPIC_PREFIX, sessionId, (unsigned long)index);

    uint32_t started = millis();
    bool ok = mqtt.publish(topic, (const char *)data, (int)length, false, CHUNK_QOS);
    uint32_t elapsed = millis() - started;

    if (ok) bytesPublished += length;
    Serial.printf("Chunk %lu/%d: %u bytes, %lu ms, %s\n",
                  (unsigned long)(index + 1), TOTAL_CHUNKS,
                  (unsigned)length, (unsigned long)elapsed, ok ? "ok" : "FAILED");
    if (elapsed > 250) {
        Serial.println("WARN: slow chunk publish; risk of I2S DMA overrun");
    }
    return ok;
}

static void mqttPublisherTask(void *argument) {
    (void)argument;
    uint32_t bytesPublished = 0;
    uint32_t chunksPublished = 0;

    for (uint32_t index = 0; index < TOTAL_CHUNKS; ++index) {
        size_t expected = CHUNK_BYTES;
        if (index == TOTAL_CHUNKS - 1) {
            expected = TOTAL_BYTES - (size_t)index * CHUNK_BYTES;
        }

        if (xQueueReceive(chunkQueue, publisherBuffer, pdMS_TO_TICKS(3000)) != pdTRUE) {
            Serial.println("ERROR: publisher queue timeout");
            publisherError = true;
            break;
        }

        if (!publishChunk(publisherBuffer, expected, index, bytesPublished)) {
            publisherError = true;
            break;
        }
        ++chunksPublished;

        if (!mqtt.loop()) {
            Serial.println("ERROR: MQTT disconnected during publish");
            publisherError = true;
            break;
        }
    }

    Serial.printf("Publisher finished: chunks=%lu bytes=%lu error=%d\n",
                  (unsigned long)chunksPublished, (unsigned long)bytesPublished,
                  publisherError ? 1 : 0);
    publisherDone = true;
    vTaskDelete(nullptr);
}

static bool captureAndPublish() {
    static int32_t rawBlock[PCM_BLOCK_SAMPLES];
    static int16_t pcmBlock[PCM_BLOCK_SAMPLES];
    static uint8_t chunkBuffer[CHUNK_BYTES];

    uint32_t samplesCaptured = 0;
    uint32_t chunksQueued = 0;
    size_t chunkLength = 0;
    uint32_t audioStarted = millis();

    while (samplesCaptured < TOTAL_SAMPLES) {
        size_t samplesWanted = PCM_BLOCK_SAMPLES;
        if (samplesCaptured + samplesWanted > TOTAL_SAMPLES) {
            samplesWanted = TOTAL_SAMPLES - samplesCaptured;
        }
        size_t bytesWanted = samplesWanted * sizeof(int32_t);

        size_t bytesRead = 0;
        while (bytesRead < bytesWanted) {
            size_t got = I2S.readBytes((char *)rawBlock + bytesRead,
                                       bytesWanted - bytesRead);
            if (got == 0) {
                Serial.println("ERROR: I2S read timeout; aborting session");
                return false;
            }
            bytesRead += got;
        }

        if (bytesRead % sizeof(int32_t) != 0) {
            Serial.println("ERROR: I2S returned a partial 32-bit frame");
            return false;
        }

        size_t samplesRead = bytesRead / sizeof(int32_t);
        for (size_t i = 0; i < samplesRead; ++i) {
            // INMP441: 24-bit sample left-justified in a 32-bit slot.
            pcmBlock[i] = (int16_t)(rawBlock[i] >> 16);
        }

        // Append PCM16 bytes to the chunk buffer and publish full chunks.
        const uint8_t *source = (const uint8_t *)pcmBlock;
        size_t remaining = samplesRead * sizeof(int16_t);
        while (remaining > 0) {
            size_t space = CHUNK_BYTES - chunkLength;
            size_t take = (remaining < space) ? remaining : space;
            memcpy(chunkBuffer + chunkLength, source, take);
            chunkLength += take;
            source += take;
            remaining -= take;

            if (chunkLength == CHUNK_BYTES) {
                if (publisherError) {
                    Serial.println("ERROR: publisher failed; aborting capture");
                    return false;
                }
                if (xQueueSend(chunkQueue, chunkBuffer,
                               pdMS_TO_TICKS(2000)) != pdTRUE) {
                    Serial.println("ERROR: publisher queue full; aborting capture");
                    return false;
                }
                ++chunksQueued;
                chunkLength = 0;
            }
        }

        samplesCaptured += samplesRead;
        delay(0);
        yield();
    }

    if (chunkLength > 0) {
        if (publisherError) {
            Serial.println("ERROR: publisher failed; aborting capture");
            return false;
        }
        if (xQueueSend(chunkQueue, chunkBuffer, pdMS_TO_TICKS(2000)) != pdTRUE) {
            Serial.println("ERROR: publisher queue full; aborting capture");
            return false;
        }
        ++chunksQueued;
        chunkLength = 0;
    }

    uint32_t elapsed = millis() - audioStarted;
    Serial.printf("Capture complete: samples=%lu chunks_queued=%lu elapsed=%lu ms\n",
                  (unsigned long)samplesCaptured,
                  (unsigned long)chunksQueued,
                  (unsigned long)elapsed);

    if (samplesCaptured != TOTAL_SAMPLES || chunksQueued != TOTAL_CHUNKS) {
        Serial.println("ERROR: capture accounting mismatch");
        return false;
    }
    return true;
}

// ---------------- Setup / loop ----------------
static void buildTopics() {
    snprintf(topicManifest, sizeof(topicManifest), "%s/audio/manifest",
             MQTT_TOPIC_PREFIX);
    snprintf(topicSensor, sizeof(topicSensor), "%s/sensor", MQTT_TOPIC_PREFIX);
    snprintf(topicStatus, sizeof(topicStatus), "%s/status", MQTT_TOPIC_PREFIX);
}

void setup() {
    Serial.begin(115200);
    delay(1500);

    Serial.println();
    Serial.println("=== AmbientScore ESP32 acquisition node ===");
    Serial.println(FIRMWARE_VERSION);
    Serial.printf("Contract: %d Hz, mono, PCM16, %d s, %d bytes, %d chunks\n",
                  SAMPLE_RATE, AUDIO_SECONDS, TOTAL_BYTES, TOTAL_CHUNKS);

    buildTopics();

    chunkQueue = xQueueCreate(CHUNK_QUEUE_LEN, CHUNK_BYTES);
    if (chunkQueue == nullptr) {
        Serial.println("FATAL: chunk queue allocation failed");
        while (true) delay(1000);
    }
    Serial.printf("Chunk queue: %d x %d bytes (%d bytes)\n",
                  CHUNK_QUEUE_LEN, CHUNK_BYTES,
                  CHUNK_QUEUE_LEN * CHUNK_BYTES);

    analogReadResolution(12);
    analogSetPinAttenuation(PIN_MQ135, ADC_11db);
    dht.begin();

    I2S.setPins(PIN_I2S_BCLK, PIN_I2S_WS, -1, PIN_I2S_DIN);
    if (!I2S.begin(I2S_MODE_STD, SAMPLE_RATE,
                   I2S_DATA_BIT_WIDTH_32BIT, I2S_SLOT_MODE_MONO)) {
        Serial.println("FATAL: I2S init failed");
        while (true) delay(1000);
    }
    Serial.println("I2S: ready");

    mqtt.begin(MQTT_HOST, MQTT_PORT, net);
    mqtt.setWill(topicStatus, "{\"state\":\"offline\"}", true, CONTROL_QOS);
    mqtt.setKeepAlive(30);
    mqtt.setTimeout(2000);
    mqtt.setCleanSession(true);

    WiFi.mode(WIFI_STA);
    WiFi.setHostname(DEVICE_ID);

    if (ensureWiFi(15000) && ensureMqtt()) {
        if (syncTime()) {
            Serial.println("NTP: time synchronized");
        } else {
            Serial.println("WARN: NTP unavailable; timestamps will be null");
        }
    }

    Serial.printf("Free heap: %u bytes\n", (unsigned)ESP.getFreeHeap());
    Serial.println("Ready. Starting 6-second acquisition sessions.");
}

void loop() {
    if (!ensureWiFi(15000) || !ensureMqtt()) {
        delay(2000);
        return;
    }

    makeSessionId();
    SensorReading sensor = readSensors();

    char timestamp[24];
    bool hasTime = formatUtcNow(timestamp, sizeof(timestamp));

    Serial.printf("\n--- Session %s ---\n", sessionId);
    publishSensor(sensor, hasTime, timestamp);

    if (!publishManifest(hasTime, timestamp)) {
        Serial.println("ERROR: manifest publish failed; skipping session");
        delay(2000);
        return;
    }

    publisherDone = false;
    publisherError = false;
    xQueueReset(chunkQueue);

    BaseType_t taskOk = xTaskCreatePinnedToCore(
        mqttPublisherTask, "mqtt_pub", 6144, nullptr, 1, nullptr, 0);
    if (taskOk != pdPASS) {
        Serial.println("ERROR: could not start MQTT publisher task");
        delay(2000);
        return;
    }

    bool captured = captureAndPublish();

    uint32_t waitStart = millis();
    while (!publisherDone && (millis() - waitStart) < 40000) {
        delay(10);
    }

    if (!publisherDone) {
        Serial.println("ERROR: publisher task did not finish; restarting");
        delay(500);
        ESP.restart();
    }

    xQueueReset(chunkQueue);

    if (!captured || publisherError) {
        Serial.println("ERROR: audio session aborted (partial data will expire on backend)");
    }

    publishStatus("online");
    Serial.printf("Free heap after session: %u bytes\n", (unsigned)ESP.getFreeHeap());
    delay(CAPTURE_INTERVAL_MS);
}
