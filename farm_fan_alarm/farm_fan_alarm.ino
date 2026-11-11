/*
 * ระบบแจ้งเตือนพัดลมดับ ฟาร์มหมู — เฟิร์มแวร์ ESP32
 * ทำตาม PROTOCOL.md (v3)
 *
 * Arduino IDE: Tools → Board → esp32 → "ESP32 Dev Module", Upload Speed 921600
 * Serial Monitor: 115200 baud, ตั้ง line ending เป็น "Newline"
 *
 * ขั้นที่ 2: WiFi + MQTT (TLS) + LWT + ส่ง status ด้วยค่าจำลอง
 */

#include <WiFi.h>
#include <Preferences.h>
#include <ArduinoJson.h>   // ต้องเป็นเวอร์ชัน 6.21.x (ใช้ StaticJsonDocument ไม่จอง heap)
#include <esp_task_wdt.h>
#include <esp_timer.h>
#include <mqtt_client.h>   // esp-mqtt ของ ESP-IDF (มากับ core ESP32)
#include <time.h>
#include <stdarg.h>

#include "secrets.h"       // ก๊อปจาก secrets.example.h แล้วกรอกค่า
#include "certs.h"

// ===== ค่าที่ปรับได้ =====
static const char *FW_VERSION = "1.0.0";

// ค่าจำลองสำหรับขั้นที่ 2 (ขั้นต่อไปจะอ่านจากขาจริง)
static const float SIM_BATT_V = 13.62f;
// ===== จบส่วนค่าที่ปรับได้ =====


// ---------- ค่าตาม PROTOCOL (ห้ามแก้ ถ้าไม่ได้แก้ PROTOCOL.md) ----------
static const char *T_ONLINE = "farm1/device/online";
static const char *T_STATUS = "farm1/device/status";
static const char *T_ALARM  = "farm1/device/alarm";
static const char *T_ACK    = "farm1/alarm/ack";
static const char *T_CMD    = "farm1/device/cmd";

static const char *MQTT_CLIENT_ID     = "esp32-farm-01";
static const int   MQTT_PORT          = 8883;
static const int   MQTT_KEEPALIVE_S   = 30;
static const uint32_t STATUS_PERIOD_MS = 30000;

// ---------- ค่าความเสถียร ----------
static const uint32_t MQTT_RETRY_MS        = 10000;            // esp-mqtt ลองต่อใหม่ทุก 10 วิ (ใน task ของมันเอง)
static const uint32_t MQTT_DEAD_RESTART_MS = 10UL * 60 * 1000; // ไม่มีสัญญาณชีพ MQTT 10 นาที → รีสตาร์ต
static const uint32_t WIFI_KICK_MIN_MS     = 15000;            // WiFi หลุด: เริ่มสั่งต่อใหม่หลัง 15 วิ
static const uint32_t WIFI_KICK_MAX_MS     = 120000;           // แล้วเว้นห่างขึ้นเรื่อยๆ ไม่เกิน 2 นาที
static const uint32_t WDT_TIMEOUT_MS       = 30000;            // loop ค้างเกิน 30 วิ → รีเซ็ต
static const uint32_t LOG_PERIOD_MS        = 5000;


// =====================================================================
// Log
// =====================================================================
static void logf(const char *fmt, ...) {
  char buf[256];
  va_list ap;
  va_start(ap, fmt);
  vsnprintf(buf, sizeof(buf), fmt, ap);
  va_end(ap);
  uint64_t ms = esp_timer_get_time() / 1000;
  Serial.printf("[%7lu.%01lu] %s\n", (unsigned long)(ms / 1000), (unsigned long)((ms % 1000) / 100), buf);
}

static uint32_t uptimeSec() {
  return (uint32_t)(esp_timer_get_time() / 1000000ULL);  // 64 บิต ไม่วนกลับที่ 49 วันแบบ millis()
}

static bool timeValid() {
  return time(nullptr) > 1700000000;  // หลังปี 2023 = ซิงก์ NTP แล้ว
}

static uint32_t epochNow() {
  return timeValid() ? (uint32_t)time(nullptr) : 0;  // PROTOCOL ข้อ 4: ยังไม่มีเวลา → 0
}

static const char *resetReasonStr(esp_reset_reason_t r) {
  switch (r) {
    case ESP_RST_POWERON:  return "power-on";
    case ESP_RST_SW:       return "software restart";
    case ESP_RST_PANIC:    return "crash/panic";
    case ESP_RST_INT_WDT:  return "interrupt watchdog";
    case ESP_RST_TASK_WDT: return "task watchdog";
    case ESP_RST_WDT:      return "other watchdog";
    case ESP_RST_BROWNOUT: return "brownout (low voltage)";
    case ESP_RST_EXT:      return "external reset";
    case ESP_RST_DEEPSLEEP:return "deep sleep";
    default:               return "unknown";
  }
}


// =====================================================================
// สถานะ (ขั้นที่ 2 = ค่าจำลอง)
// =====================================================================
struct DeviceState {
  bool  fanFault = false;
  bool  sirenOn = false;
  bool  battLow = false;
  bool  powerLikelyOut = false;
  float batt = SIM_BATT_V;
};
static DeviceState st;
static uint32_t bootCount = 0;

static const char *activeAlarmId() {
  return nullptr;  // ขั้นที่ 3 จะใส่ระบบ alarm
}


// =====================================================================
// MQTT (esp-mqtt รันใน task ของตัวเอง → loop() ไม่ค้างตอนต่อ TLS)
// =====================================================================
static esp_mqtt_client_handle_t mqtt = nullptr;
static volatile bool     mqttConnected = false;
static volatile bool     mqttConnectedEvent = false;  // MQTT task ตั้ง, loop() เป็นคนจัดการ
static volatile uint32_t mqttLastAliveMs = 0;         // ครั้งล่าสุดที่ MQTT ทำงานได้จริง (connect/PUBACK/ได้ข้อมูล)
static volatile uint32_t mqttConnectCount = 0;

struct RxMsg {
  char topic[40];
  char data[320];
};
static QueueHandle_t rxQueue = nullptr;

static void onMqttEvent(void *, esp_event_base_t, int32_t eventId, void *eventData) {
  esp_mqtt_event_handle_t e = (esp_mqtt_event_handle_t)eventData;
  switch ((esp_mqtt_event_id_t)eventId) {
    case MQTT_EVENT_CONNECTED:
      mqttConnected = true;
      mqttLastAliveMs = millis();
      mqttConnectCount = mqttConnectCount + 1;
      logf("MQTT connected (#%lu)", (unsigned long)mqttConnectCount);
      esp_mqtt_client_subscribe_single(e->client, T_CMD, 1);
      esp_mqtt_client_subscribe_single(e->client, T_ACK, 1);
      mqttConnectedEvent = true;
      break;

    case MQTT_EVENT_DISCONNECTED:
      if (mqttConnected) logf("MQTT disconnected");
      mqttConnected = false;
      break;

    case MQTT_EVENT_PUBLISHED:  // broker ตอบ PUBACK ของ QoS 1
      mqttLastAliveMs = millis();
      break;

    case MQTT_EVENT_DATA: {
      mqttLastAliveMs = millis();
      // ข้อความของเราเล็ก ถ้ามาเป็นชิ้นๆ (ใหญ่เกิน buffer) ให้ทิ้ง
      if (e->current_data_offset != 0 || e->data_len != e->total_data_len) break;
      RxMsg m;
      if (e->topic_len <= 0 || e->topic_len >= (int)sizeof(m.topic) || e->data_len >= (int)sizeof(m.data)) {
        logf("MQTT rx dropped (too big): topic_len=%d data_len=%d", e->topic_len, e->data_len);
        break;
      }
      memcpy(m.topic, e->topic, e->topic_len);
      m.topic[e->topic_len] = '\0';
      memcpy(m.data, e->data, e->data_len);
      m.data[e->data_len] = '\0';
      if (xQueueSend(rxQueue, &m, 0) != pdTRUE) logf("MQTT rx queue full, dropped %s", m.topic);
      break;
    }

    case MQTT_EVENT_ERROR:
      if (e->error_handle) {
        const esp_mqtt_error_codes_t *err = e->error_handle;
        if (err->error_type == MQTT_ERROR_TYPE_TCP_TRANSPORT) {
          logf("MQTT error: transport esp_err=0x%x (%s) tls_stack=0x%x sock_errno=%d",
               err->esp_tls_last_esp_err, esp_err_to_name(err->esp_tls_last_esp_err),
               err->esp_tls_stack_err, err->esp_transport_sock_errno);
        } else if (err->error_type == MQTT_ERROR_TYPE_CONNECTION_REFUSED) {
          // 4 = user/password ผิด, 5 = ไม่มีสิทธิ์
          logf("MQTT error: broker refused connection, code=%d (4=bad user/pass, 5=not authorized)",
               err->connect_return_code);
        } else {
          logf("MQTT error: type=%d", err->error_type);
        }
      }
      break;

    default:
      break;
  }
}

static void mqttStart() {
  esp_mqtt_client_config_t cfg = {};
  cfg.broker.address.hostname = MQTT_HOST;
  cfg.broker.address.port = MQTT_PORT;
  cfg.broker.address.transport = MQTT_TRANSPORT_OVER_SSL;
  cfg.broker.verification.certificate = ROOT_CA_PEM;  // ตรวจใบรับรองจริง (ISRG Root X1 + X2)
  cfg.credentials.username = MQTT_USER;
  cfg.credentials.client_id = MQTT_CLIENT_ID;
  cfg.credentials.authentication.password = MQTT_PASS;
  cfg.session.protocol_ver = MQTT_PROTOCOL_V_3_1_1;
  cfg.session.keepalive = MQTT_KEEPALIVE_S;
  cfg.session.last_will.topic = T_ONLINE;  // PROTOCOL ข้อ 3.1
  cfg.session.last_will.msg = "offline";
  cfg.session.last_will.msg_len = 7;
  cfg.session.last_will.qos = 1;
  cfg.session.last_will.retain = 1;
  cfg.network.reconnect_timeout_ms = MQTT_RETRY_MS;
  cfg.network.timeout_ms = 15000;
  cfg.task.stack_size = 8192;
  cfg.buffer.size = 1024;
  cfg.outbox.limit = 8 * 1024;  // ข้อความค้างส่งไม่เกิน 8KB กัน RAM เต็มตอนเน็ตแย่

  mqtt = esp_mqtt_client_init(&cfg);
  if (!mqtt) {
    logf("MQTT init FAILED (out of memory?) — will retry");
    return;
  }
  esp_mqtt_client_register_event(mqtt, MQTT_EVENT_ANY, onMqttEvent, nullptr);
  esp_err_t err = esp_mqtt_client_start(mqtt);
  logf("MQTT start -> %s:%d as %s (%s)", MQTT_HOST, MQTT_PORT, MQTT_CLIENT_ID, esp_err_to_name(err));
}

// ใส่ข้อความเข้าคิวของ esp-mqtt (ไม่บล็อก) ส่งตามลำดับที่เรียก QoS 1 ทุกข้อความ
static bool mqttPublish(const char *topic, const char *payload, bool retain) {
  if (!mqtt || !mqttConnected) {
    logf("PUB skipped (MQTT not connected): %s", topic);
    return false;
  }
  int id = esp_mqtt_client_enqueue(mqtt, topic, payload, 0, 1, retain ? 1 : 0, true);
  logf("PUB %s %s%s", topic, payload, id < 0 ? "  <-- FAILED" : "");
  return id >= 0;
}


// =====================================================================
// ข้อความ status (PROTOCOL ข้อ 4.1)
// =====================================================================
static uint32_t statusSeq = 0;
static uint32_t lastStatusMs = 0;

static void publishStatus(const char *why) {
  lastStatusMs = millis();
  if (!mqttConnected) return;

  char battStr[12];
  snprintf(battStr, sizeof(battStr), "%.2f", st.batt);

  StaticJsonDocument<512> doc;
  doc["v"] = 1;
  doc["ts"] = epochNow();
  doc["seq"] = ++statusSeq;
  doc["fanFault"] = st.fanFault;
  doc["sirenOn"] = st.sirenOn;
  doc["switchOff"] = st.fanFault && !st.sirenOn;
  doc["batt"] = serialized(battStr);  // ทศนิยม 2 ตำแหน่งพอดี
  doc["battLow"] = st.battLow;
  doc["powerLikelyOut"] = st.powerLikelyOut;
  const char *aid = activeAlarmId();
  if (aid) doc["alarmId"] = aid;
  else     doc["alarmId"] = nullptr;
  doc["rssi"] = WiFi.RSSI();
  doc["uptime"] = uptimeSec();
  doc["fw"] = FW_VERSION;

  char buf[400];
  serializeJson(doc, buf, sizeof(buf));
  logf("status (%s)", why);
  mqttPublish(T_STATUS, buf, true);
}

// เรียกจาก loop() หลัง MQTT connect สำเร็จ (PROTOCOL ข้อ 3.1, 5.4)
static void onMqttConnectedInLoop() {
  mqttPublish(T_ONLINE, "online", true);
  // ขั้นที่ 3: publish alarm ล่าสุดตรงนี้ (ก่อน status)
  publishStatus("after connect");
}

// ขั้นที่ 3 จะจัดการ cmd / ack ตรงนี้
static void processRx() {
  RxMsg m;
  while (xQueueReceive(rxQueue, &m, 0) == pdTRUE) {
    logf("RX %s %s", m.topic, m.data);
  }
}


// =====================================================================
// WiFi — ต่อใหม่เองเมื่อเราเตอร์รีสตาร์ต (ไม่บล็อก loop)
// =====================================================================
static uint32_t wifiDownSinceMs = 0;
static uint32_t wifiLastKickMs = 0;
static uint32_t wifiKickIntervalMs = WIFI_KICK_MIN_MS;

static void onWifiEvent(WiFiEvent_t event, WiFiEventInfo_t info) {
  switch (event) {
    case ARDUINO_EVENT_WIFI_STA_GOT_IP:
      logf("WiFi connected, IP=%s RSSI=%d dBm", WiFi.localIP().toString().c_str(), WiFi.RSSI());
      break;
    case ARDUINO_EVENT_WIFI_STA_DISCONNECTED:
      logf("WiFi disconnected, reason=%d", info.wifi_sta_disconnected.reason);
      break;
    default:
      break;
  }
}

static void wifiStart() {
  WiFi.persistent(false);   // ไม่เขียน flash ทุกครั้งที่ต่อ
  WiFi.mode(WIFI_STA);
  WiFi.setSleep(false);     // ปิด power save เพื่อความเสถียร
  WiFi.setAutoReconnect(true);
  WiFi.setHostname("farm-esp32");
  WiFi.onEvent(onWifiEvent);
  WiFi.begin(WIFI_SSID, WIFI_PASS);
  logf("WiFi connecting to \"%s\" ...", WIFI_SSID);
}

static void wifiLoop(uint32_t now) {
  if (WiFi.status() == WL_CONNECTED) {
    wifiDownSinceMs = 0;
    wifiKickIntervalMs = WIFI_KICK_MIN_MS;
    if (!mqtt) mqttStart();  // เริ่ม MQTT ครั้งแรกเมื่อมี WiFi
    return;
  }
  if (wifiDownSinceMs == 0) {
    wifiDownSinceMs = now;
    wifiLastKickMs = now;
    return;
  }
  // auto-reconnect ของ ESP32 บางครั้งไม่ลองต่อใหม่ → สั่งเองแบบเว้นช่วงห่างขึ้นเรื่อยๆ
  if (now - wifiLastKickMs >= wifiKickIntervalMs) {
    logf("WiFi down %lus, retrying (next retry in %lus)",
         (unsigned long)((now - wifiDownSinceMs) / 1000), (unsigned long)(wifiKickIntervalMs / 1000));
    WiFi.disconnect();
    WiFi.begin(WIFI_SSID, WIFI_PASS);
    wifiLastKickMs = now;
    wifiKickIntervalMs = min(wifiKickIntervalMs * 2, WIFI_KICK_MAX_MS);
  }
}


// =====================================================================
// Watchdog / รีสตาร์ต
// =====================================================================
static void watchdogStart() {
  esp_task_wdt_config_t c = {};
  c.timeout_ms = WDT_TIMEOUT_MS;
  c.idle_core_mask = 1 << 0;  // เหมือนค่าเดิมของ core
  c.trigger_panic = true;     // ค้าง → รีเซ็ตบอร์ด
  if (esp_task_wdt_reconfigure(&c) != ESP_OK) esp_task_wdt_init(&c);
  esp_err_t err = esp_task_wdt_add(nullptr);  // เฝ้า loop()
  logf("Task watchdog %lus (%s)", (unsigned long)(WDT_TIMEOUT_MS / 1000), esp_err_to_name(err));
}

static void restartNow(const char *why) {
  logf("RESTARTING: %s", why);
  // ขั้นที่ 3: เก็บ id ของ FAN_STOP ใน RTC memory ตรงนี้ (PROTOCOL ข้อ 5.5)
  Serial.flush();
  delay(200);
  esp_restart();
}

static void healthLoop(uint32_t now) {
  // MQTT ไม่มีสัญญาณชีพ 10 นาที (ต่อไม่ได้ หรือต่อค้างแต่ส่งไม่ออก) → รีสตาร์ต
  if (now - mqttLastAliveMs > MQTT_DEAD_RESTART_MS) {
    restartNow("no working MQTT connection for 10 minutes");
  }
}


// =====================================================================
// Serial: log ทุก 5 วิ + คำสั่งทดสอบ
// =====================================================================
static void printTimeStr(char *out, size_t n) {
  if (!timeValid()) {
    snprintf(out, n, "not synced");
    return;
  }
  time_t t = time(nullptr);
  struct tm tm;
  localtime_r(&t, &tm);
  strftime(out, n, "%Y-%m-%d %H:%M:%S", &tm);
}

static void printStatusLine() {
  char ts[24];
  printTimeStr(ts, sizeof(ts));
  bool wifiOk = WiFi.status() == WL_CONNECTED;
  logf("WiFi=%s RSSI=%d MQTT=%s up=%lus heap=%lu time=%s",
       wifiOk ? "OK" : "DOWN", wifiOk ? WiFi.RSSI() : 0,
       mqttConnected ? "connected" : "disconnected",
       (unsigned long)uptimeSec(), (unsigned long)ESP.getFreeHeap(), ts);
}

static void printFullStatus() {
  printStatusLine();
  logf("fw=%s boot#%lu mqttConnects=%lu statusSeq=%lu",
       FW_VERSION, (unsigned long)bootCount, (unsigned long)mqttConnectCount, (unsigned long)statusSeq);
  logf("fanFault=%d sirenOn=%d switchOff=%d batt=%.2f battLow=%d powerLikelyOut=%d alarmId=%s",
       st.fanFault, st.sirenOn, st.fanFault && !st.sirenOn, st.batt, st.battLow, st.powerLikelyOut,
       activeAlarmId() ? activeAlarmId() : "null");
}

static void handleCommand(char *cmd) {
  if (strcmp(cmd, "status") == 0) {
    printFullStatus();
  } else if (cmd[0] != '\0') {
    logf("unknown command '%s' (try: status)", cmd);
  }
}

static void serialLoop() {
  static char line[48];
  static size_t len = 0;
  while (Serial.available() > 0) {
    char c = (char)Serial.read();
    if (c == '\r' || c == '\n') {
      line[len] = '\0';
      if (len > 0) handleCommand(line);
      len = 0;
    } else if (len < sizeof(line) - 1) {
      line[len++] = (char)tolower((unsigned char)c);
    }
  }
}


// =====================================================================
void setup() {
  Serial.begin(115200);
  delay(300);
  Serial.println();

  Preferences prefs;
  prefs.begin("farm", false);
  bootCount = prefs.getUInt("boot", 0) + 1;
  prefs.putUInt("boot", bootCount);
  prefs.end();

  logf("=== Farm fan alarm fw %s, boot #%lu, reset reason: %s ===",
       FW_VERSION, (unsigned long)bootCount, resetReasonStr(esp_reset_reason()));
  if (strstr(WIFI_SSID, "YOUR_") || strstr(MQTT_HOST, "YOUR_") || strstr(MQTT_PASS, "YOUR_")) {
    logf("!!! secrets.h still has placeholder values — edit it and upload again !!!");
  }

  rxQueue = xQueueCreate(8, sizeof(RxMsg));
  watchdogStart();
  mqttLastAliveMs = millis();

  wifiStart();
  configTzTime("ICT-7", "pool.ntp.org", "time.google.com", "time.cloudflare.com");  // Asia/Bangkok (UTC+7)
}

void loop() {
  esp_task_wdt_reset();
  uint32_t now = millis();

  serialLoop();
  wifiLoop(now);

  if (mqttConnectedEvent) {
    mqttConnectedEvent = false;
    onMqttConnectedInLoop();
  }
  processRx();

  if (mqttConnected && now - lastStatusMs >= STATUS_PERIOD_MS) {
    publishStatus("periodic");
  }

  static bool timeWasValid = false;
  if (!timeWasValid && timeValid()) {
    timeWasValid = true;
    char ts[24];
    printTimeStr(ts, sizeof(ts));
    logf("NTP time synced: %s (Asia/Bangkok)", ts);
  }

  static uint32_t lastLogMs = 0;
  if (now - lastLogMs >= LOG_PERIOD_MS) {
    lastLogMs = now;
    printStatusLine();
  }

  healthLoop(now);
  delay(10);
}
