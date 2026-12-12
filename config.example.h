#pragma once

// Copy this file to config.h and fill in your local values.
// config.h is gitignored and must never be committed.

// ---- Wi-Fi ----
#define WIFI_SSID       "YOUR_WIFI_SSID"
#define WIFI_PASSWORD   "YOUR_WIFI_PASSWORD"

// ---- MQTT broker ----
// broker.hivemq.com is a shared public test broker: topics are visible to
// everyone and the connection is not encrypted. Do not reuse real credentials.
// Use the laptop's LAN IP instead if you switch to a local Mosquitto broker.
#define MQTT_HOST       "broker.hivemq.com"
#define MQTT_PORT       1883
#define MQTT_USERNAME   "YOUR_MQTT_USERNAME"  // empty for anonymous local broker
#define MQTT_PASSWORD   "YOUR_MQTT_PASSWORD"

// Control messages (manifest/sensor/status) use QoS 1.
// Audio chunks default to QoS 0: the public broker is remote, and waiting for
// a PUBACK on every 4 KB chunk during capture would starve the I2S DMA buffer.
// TCP still retransmits lost packets; the backend detects missing chunks and
// discards incomplete sessions.
#define CONTROL_QOS     1
#define CHUNK_QOS       0

// ---- Identity / topics ----
#define DEVICE_ID           "ambient-esp32-01"
#define MQTT_TOPIC_PREFIX   "ambient/esp32"

// ---- NTP (UTC timestamps) ----
#define NTP_SERVER_1    "pool.ntp.org"
#define NTP_SERVER_2    "time.google.com"

// ---- Capture cadence ----
// Pause between completed 6-second sessions.
#define CAPTURE_INTERVAL_MS 1000
