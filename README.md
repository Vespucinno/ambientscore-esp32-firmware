# AmbientScore ESP32 acquisition node (Phase 2)

This firmware is an **acquisition + MQTT transport node only**. It captures six
seconds of audio, reads DHT22/MQ-135, and publishes the data. It does **not**
preprocess audio, extract features, or run any model.

## Hardware / wiring

| Signal | ESP32 pin |
|---|---|
| INMP441 BCLK / SCK | GPIO 32 |
| INMP441 WS / LRC | GPIO 25 |
| INMP441 SD / DOUT | GPIO 33 |
| INMP441 L/R | GND |
| INMP441 VDD | 3V3 |
| INMP441 GND | GND |
| DHT22 DATA | GPIO 4 |
| MQ-135 AO | GPIO 34 (max 3.3 V) |

Board: ESP32 DevKit V1 / ESP32-WROOM-32 (no PSRAM).
Arduino-ESP32 core: **3.x/4.x** (uses `ESP_I2S.h` + `I2SClass`).

## Required Arduino libraries

- ESP32 core with `ESP_I2S` (tested with 4.0.0)
- **MQTT** by Joel Gaehwiler (tested 2.6.0) — provides QoS 1 publish
- **DHT sensor library** (Adafruit, 1.4.7) + Adafruit Unified Sensor
- **ArduinoJson** (7.x)

`PubSubClient` is intentionally not used because it cannot publish with QoS 1.

## Configure

1. Copy `config.example.h` to `config.h`.
2. Set Wi-Fi credentials and the laptop's LAN IP for `MQTT_HOST`
   (do **not** use `localhost`).
3. Set `DEVICE_ID` (must be unique per node).

`config.h` is gitignored. Never commit credentials.

## Build / upload

- Arduino IDE → board **ESP32 Dev Module**, upload speed 115200.
- Open Serial Monitor at 115200.
- The sketch compiles without `config.h` (uses placeholders + a `#warning`),
  but it will not connect until `config.h` exists.

## MQTT contract

Topics use `MQTT_TOPIC_PREFIX` (default `ambient/esp32`).

- `ambient/esp32/sensor` — JSON, QoS 1, published once per session.
- `ambient/esp32/audio/manifest` — JSON, QoS 1.
- `ambient/esp32/audio/chunk/{session_id}/{chunk_index}` — **raw binary**,
  QoS 1. Chunk indices start at 0.
- `ambient/esp32/status` — JSON, QoS 1, retained; LWT publishes
  `{"state":"offline"}` on disconnect.

Manifest (192,000 bytes total, 4,096-byte chunks, 47 chunks; last is 3,584 B):

```json
{
  "device_id": "ambient-esp32-01",
  "session_id": "ambient-esp32-01-1730000000-42",
  "firmware": "ambient-esp32/0.2.0",
  "timestamp": "2026-12-10T10:00:00Z",
  "uptime_ms": 123456,
  "sample_rate": 16000,
  "channels": 1,
  "format": "pcm_s16le",
  "total_samples": 96000,
  "total_bytes": 192000,
  "chunk_size": 4096,
  "total_chunks": 47
}
```

`timestamp` is `null` when NTP is unavailable. The backend can fall back to
`uptime_ms` and its own receive time.

## Transport hardening for HiveMQ (Phase 3)

- **Control messages QoS 1:** manifest, sensor, status, and the LWT.
- **Audio chunks QoS 0:** the public HiveMQ broker is remote. Waiting for a
  PUBACK per 4 KB chunk while recording would starve the I2S DMA buffer.
  TCP still retransmits lost packets; the backend/probe detects missing chunks
  and discards incomplete sessions.
- **Publish decoupled from capture:** audio capture runs on the Arduino loop
  task (core 1). A separate core-0 task publishes chunks from a 16-chunk queue
  (`16 x 4096 = 64 KB`, about 1.5 s of audio). A 228–408 ms WAN publish spike
  therefore does not stop I2S reads.
- If the queue is full for 2 s, or the publisher fails, the session is aborted.
- `TCP_NODELAY` is enabled on the MQTT socket. Without it, Nagle + delayed ACK
  made every other 4 KB publish take ~400 ms and stretched a 6 s capture to
  ~8.7 s (queue full). After the fix, publishes should be a few ms and capture
  should stay near 6.0–6.2 s.
- Measured against `broker.hivemq.com` from a laptop simulator: average publish
  14–18 ms, occasional spikes 228–408 ms. A local broker is faster and safer;
  the HiveMQ public broker is best-effort and unencrypted.

## Expected serial output (per session)

```
Chunk queue: 16 x 4096 bytes (65536 bytes)
--- Session ambient-esp32-01-... ---
Sensor publish: ok (temp=28.50 hum=65.00) mq135=1200
Manifest publish: ok (nnn bytes JSON)
Capture complete: samples=96000 chunks_queued=47 elapsed=....
Publisher finished: chunks=47 bytes=192000 error=0
Chunk 1/47 ... Chunk 47/47: 3584 bytes ...
```

## Verification

The Phase 3 tools validate chunk reassembly without the backend:

```powershell
# terminal 1: probe (wait for tools/recordings/probe_ready.txt)
python tools/mqtt_probe.py --prefix "ambient/esp32" --sessions 1 --timeout 120

# terminal 2 (optional, no hardware): simulate a session
python tools/mqtt_simulate.py --prefix "ambient/rizky/probe-test" --sessions 1
```

See `tools/README.md` for duplicate, out-of-order, dropped-chunk, and
chunks-before-manifest tests. Acceptance: 47 chunks, 192,000 bytes, 96,000
frames, valid 16 kHz mono PCM16 WAV.

## Notes and limitations

- **Streaming, not buffering:** 192 KB cannot be stored in ESP32-WROOM RAM.
  Audio is captured into a 16-chunk queue and published by a core-0 task. The
  queue absorbs about 1.5 s of publish stalls; if it stays full for 2 s, the
  session is aborted.
- Control publishes (manifest/sensor/status) are QoS 1 and can block up to the
  2 s timeout; they run before/after capture, not between chunks. Audio chunks
  are QoS 0; the backend/probe detects missing chunks and drops the session.
- The public HiveMQ broker is shared and unencrypted, and can be slow. For
  anything beyond a demo, use a unique topic prefix and a private broker
  (HiveMQ Cloud with TLS or a local Mosquitto).
- If Wi-Fi/MQTT drops mid-session, the firmware aborts that session and never
  reuses its `session_id`.
- DHT22 failures publish `null`, never `0`.
- MQ-135 is raw ADC only (12-bit, 11 dB attenuation); no AQI/CO2 conversion.
- `(int16_t)(raw >> 16)` matches how the training WAVs were produced from the
  INMP441.
- No audio preprocessing or inference exists in this firmware.
