/*
 * ระบบแจ้งเตือนพัดลมดับ ฟาร์มหมู — เฟิร์มแวร์ ESP32
 * ทำตาม PROTOCOL.md (v6) — broker: EMQX Cloud Serverless
 *
 * Arduino IDE: Tools → Board → esp32 → "ESP32 Dev Module"
 *              Partition Scheme ต้องเป็น "Default 4MB with spiffs" (มีช่อง OTA 2 ช่อง)
 * Serial Monitor: 115200 baud, ตั้ง line ending เป็น "Newline"
 *
 * ขั้นที่ 4: วัดแรงดันแบตจริง (ยังไม่ได้ปรับเทียบ — ดู BATT_CAL / POWER_OUT_V)
 * มีแล้ว: อ่านขา + debounce + alarm + test/ping/ack + id ข้ามรีสตาร์ต + OTA
 */

#include <WiFi.h>
#include <Preferences.h>
#include <ArduinoJson.h>   // ต้องเป็นเวอร์ชัน 6.21.x (ใช้ StaticJsonDocument ไม่จอง heap)
#include <esp_task_wdt.h>
#include <esp_timer.h>
#include <esp_ota_ops.h>
#include <esp_http_client.h>
#include <esp_crt_bundle.h>
#include <mbedtls/sha256.h>
#include <mqtt_client.h>   // esp-mqtt ของ ESP-IDF (มากับ core ESP32)
#include <time.h>
#include <stdarg.h>

#include "secrets.h"       // ก๊อปจาก secrets.example.h แล้วกรอกค่า
#include "certs.h"
#include "types.h"

// ===== ค่าที่ปรับได้ =====
static const char *FW_VERSION = "1.0.0";   // เปลี่ยนทุกครั้งที่ทำไฟล์ OTA ใหม่ (ต้องตรงกับ "version" ในคำสั่ง ota)

// ขาสัญญาณ (PROTOCOL ข้อ 6) — ใช้ INPUT_PULLUP เสมอ
static const uint8_t PIN_A    = 32;  // fanFault (ตอนนี้พ่วงกับจุด B)
static const uint8_t PIN_B    = 33;  // sirenOn (จุด B = ขั้วบวกลำโพง)
static const uint8_t PIN_BATT = 34;  // แรงดันแบตผ่านตัวแบ่ง 150k/33k

// ขั้วสัญญาณ: true = ไฟเข้า PC817 → อ่านได้ LOW (ลำโพงดัง = LOW)
static const bool A_ACTIVE_LOW = true;
static const bool B_ACTIVE_LOW = true;

// แบต
static const bool  USE_SIM_BATT     = true;    // (ชั่วคราว) วงจรวัดแบตยังอ่านได้ ~0.8V → ส่งค่าจำลองกัน battLow/powerLikelyOut หลอก
                                                // แก้วงจรแล้วเปลี่ยนเป็น false (ดูค่า ADC raw ใน log ทุก 5 วิ)
static const float SIM_BATT_V       = 13.62f;  // ค่าที่ส่งเมื่อ USE_SIM_BATT = true
static const float BATT_DIVIDER     = 183.0f / 33.0f;  // (150k + 33k) / 33k
static const float BATT_CAL         = 1.000f;  // ค่าคูณปรับเทียบ (ขั้นที่ 4)
static const bool  POWER_OUT_ENABLED = true;   // ปิด (false) ถ้าแรงดันตอนชาร์จ/ไม่ชาร์จต่างกันไม่ถึง 0.5V
static const float POWER_OUT_V      = 13.0f;   // ต่ำกว่านี้ 60 วิ = น่าจะไฟบ้านดับ (ต้องปรับเทียบ)
// ===== จบส่วนค่าที่ปรับได้ =====


// ---------- ค่าตาม PROTOCOL (ห้ามแก้ ถ้าไม่ได้แก้ PROTOCOL.md) ----------
static const char *T_ONLINE = "farm1/device/online";
static const char *T_STATUS = "farm1/device/status";
static const char *T_ALARM  = "farm1/device/alarm";
static const char *T_ACK    = "farm1/alarm/ack";
static const char *T_CMD    = "farm1/device/cmd";

static const char *MQTT_CLIENT_ID      = "esp32-farm-01";
static const int   MQTT_PORT           = 8883;
static const int   MQTT_KEEPALIVE_S    = 30;
static const uint32_t STATUS_PERIOD_MS = 30000;   // ข้อ 5.4
static const uint32_t ALARM_PERIOD_MS  = 30000;   // ข้อ 5.4
static const uint32_t A_ON_MS          = 3000;    // section 5.1 (v8)
static const uint32_t A_OFF_MS         = 10000;
static const uint32_t B_DEBOUNCE_MS    = 2000;
static const uint32_t TEST_TIMEOUT_MS  = 120000;  // ข้อ 4.4
static const uint32_t BATT_HOLD_MS     = 60000;   // ข้อ 5.3
static const float    BATT_LOW_V       = 11.8f;
static const float    BATT_LOW_CLEAR_V = 12.2f;
static const float    POWER_OUT_HYST_V = 0.3f;
static const uint32_t OTA_VERIFY_MS    = 5UL * 60 * 1000;  // ข้อ 4.5 ข้อย่อย 5

// ---------- ค่าความเสถียร ----------
static const uint32_t MQTT_RETRY_MS        = 10000;            // esp-mqtt ลองต่อใหม่ทุก 10 วิ (ใน task ของมันเอง)
static const uint32_t MQTT_DEAD_RESTART_MS = 10UL * 60 * 1000; // ไม่มีสัญญาณชีพ MQTT 10 นาที → รีสตาร์ต
static const uint32_t WIFI_KICK_MIN_MS     = 15000;            // WiFi หลุด: เริ่มสั่งต่อใหม่หลัง 15 วิ
static const uint32_t WIFI_KICK_MAX_MS     = 120000;           // แล้วเว้นห่างขึ้นเรื่อยๆ ไม่เกิน 2 นาที
static const uint32_t WDT_TIMEOUT_MS       = 30000;            // loop ค้างเกิน 30 วิ → รีเซ็ต
static const uint32_t LOG_PERIOD_MS        = 5000;
static const uint32_t OTA_FLUSH_TIMEOUT_MS = 15000;            // รอ PUBACK ก่อนรีบูต OTA


// =====================================================================
// Log / เวลา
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

// เวลาที่ผ่านไปตั้งแต่ since (ms) — ใช้ millis() ณ ตอนเรียก และไม่ติดลบ
// (since อาจถูกตั้งหลังจากที่ loop() อ่านเวลาไว้ หรือถูกตั้งจาก task อื่น)
static uint32_t elapsedMs(uint32_t since) {
  int32_t d = (int32_t)(millis() - since);
  return d < 0 ? 0 : (uint32_t)d;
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

// เหตุที่เกิดก่อนซิงก์ NTP: พอได้เวลาแล้วย้อนคำนวณจาก millis() ให้ (ครั้งเดียว แล้วจำไว้)
static void fillEpoch(uint32_t &epoch, uint32_t atMs) {
  if (epoch == 0 && timeValid()) epoch = (uint32_t)time(nullptr) - (millis() - atMs) / 1000;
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
// ขาสัญญาณ + debounce
// =====================================================================
static int8_t simA = -1, simB = -1;   // -1 = อ่านขาจริง, 0/1 = จำลองจากคำสั่ง Serial
static float  simBatt = -1;           // < 0 = ไม่จำลอง

static bool rawActive(uint8_t pin, bool activeLow, int8_t sim) {
  if (sim >= 0) return sim == 1;
  bool level = digitalRead(pin) == HIGH;
  return activeLow ? !level : level;
}
static bool rawA() { return rawActive(PIN_A, A_ACTIVE_LOW, simA); }
static bool rawB() { return rawActive(PIN_B, B_ACTIVE_LOW, simB); }

struct Debounce {
  bool stable = false;     // ค่าที่ผ่าน debounce แล้ว
  bool last = false;       // ค่าดิบล่าสุด
  uint32_t since = 0;      // ค่าดิบเป็นแบบนี้มาตั้งแต่เมื่อไร
  void begin(bool raw, uint32_t now) { last = raw; since = now; }
  // คืน true เมื่อ stable เปลี่ยน
  bool update(bool raw, uint32_t now, uint32_t onMs, uint32_t offMs) {
    if (raw != last) { last = raw; since = now; }
    if (raw != stable && now - since >= (raw ? onMs : offMs)) {
      stable = raw;
      return true;
    }
    return false;
  }
};
static Debounce dbA, dbB;


// =====================================================================
// แบต (PROTOCOL ข้อ 5.3)
// =====================================================================
static float battAdcMv = 0;      // แรงดันที่ขา GPIO34 (กรองแล้ว)
static float battMeasured = 0;   // แรงดันแบตที่คำนวณจาก ADC
static bool  battLow = false, powerOut = false;
static bool  battLowPending = false, powerOutPending = false;
static uint32_t battLowSince = 0, powerOutSince = 0;

static float battV() {
  if (simBatt >= 0) return simBatt;
  return USE_SIM_BATT ? SIM_BATT_V : battMeasured;
}

static void battSample() {
  uint32_t sum = 0;
  for (int i = 0; i < 16; i++) sum += analogReadMilliVolts(PIN_BATT);
  float mv = sum / 16.0f;
  battAdcMv = (battAdcMv == 0) ? mv : battAdcMv * 0.8f + mv * 0.2f;  // กรองค่ากระพือ
  battMeasured = battAdcMv / 1000.0f * BATT_DIVIDER * BATT_CAL;
}

// เงื่อนไข "ต่ำกว่าเกณฑ์ต่อเนื่อง holdMs" + กลับเมื่อเกิน clearV
static void holdFlag(bool &flag, bool &pending, uint32_t &since, float v, float lowV, float clearV, uint32_t now) {
  if (!flag) {
    if (v < lowV) {
      if (!pending) { pending = true; since = now; }
      else if (now - since >= BATT_HOLD_MS) { flag = true; pending = false; }
    } else {
      pending = false;
    }
  } else if (v > clearV) {
    flag = false;
  }
}

static void battLoop(uint32_t now) {
  static uint32_t lastSampleMs = 0;
  if (now - lastSampleMs < 250) return;
  lastSampleMs = now;
  battSample();
  float v = battV();
  holdFlag(battLow, battLowPending, battLowSince, v, BATT_LOW_V, BATT_LOW_CLEAR_V, now);
  if (POWER_OUT_ENABLED) {
    holdFlag(powerOut, powerOutPending, powerOutSince, v, POWER_OUT_V, POWER_OUT_V + POWER_OUT_HYST_V, now);
  } else {
    powerOut = false;
  }
}


// =====================================================================
// Alarm (PROTOCOL ข้อ 4.2, 5.1, 5.5) — active ได้ทีละตัวเสมอ
// =====================================================================
struct Alarm {
  bool exists = false;     // มี alarm ตั้งแต่บูตแล้วหรือยัง (ไว้ส่งซ้ำหลัง reconnect)
  bool active = false;
  AlarmType type = AT_FAN_STOP;
  char id[24] = "";
  uint32_t startedAt = 0, startMs = 0;
  uint32_t clearedAt = 0, clearMs = 0;
};
static Alarm al;
static uint32_t bootCount = 0;
static uint32_t alarmCounter = 0;
static uint32_t lastAlarmPubMs = 0;

static bool fanFault() { return dbA.stable; }
static bool sirenOn()  { return dbB.stable; }
static bool switchOff() { return fanFault() && !sirenOn(); }

static const char *activeAlarmId() {
  return al.active ? al.id : nullptr;  // รวม TEST (v2)
}

// ---- id ของ FAN_STOP ที่รอดการรีสตาร์ตด้วยซอฟต์แวร์ (ข้อ 5.5) — struct อยู่ใน types.h ----
RTC_NOINIT_ATTR static RtcAlarm rtcAlarm;
static const uint32_t RTC_MAGIC = 0xFA11A1A5;

static uint32_t rtcChecksum(const RtcAlarm &r) {
  uint32_t h = 2166136261u ^ r.startedAt;
  for (size_t i = 0; i < sizeof(r.id); i++) h = (h ^ (uint8_t)r.id[i]) * 16777619u;
  return h;
}
static void rtcSave() {
  rtcAlarm.magic = RTC_MAGIC;
  strlcpy(rtcAlarm.id, al.id, sizeof(rtcAlarm.id));
  rtcAlarm.startedAt = al.startedAt;
  rtcAlarm.check = rtcChecksum(rtcAlarm);
}
static void rtcClear() {
  rtcAlarm.magic = 0;
  rtcAlarm.check = 0;
}

static bool restoredValid = false;     // มี id จากรอบก่อนรอใช้
static char restoredId[24] = "";
static uint32_t restoredStartedAt = 0;

static void rtcLoadAtBoot(esp_reset_reason_t why) {
  bool softReset = why == ESP_RST_SW || why == ESP_RST_PANIC || why == ESP_RST_INT_WDT ||
                   why == ESP_RST_TASK_WDT || why == ESP_RST_WDT;
  bool ok = rtcAlarm.magic == RTC_MAGIC && rtcAlarm.check == rtcChecksum(rtcAlarm) &&
            memchr(rtcAlarm.id, '\0', sizeof(rtcAlarm.id)) != nullptr && rtcAlarm.id[0] == 'b';
  if (softReset && ok) {
    restoredValid = true;
    strlcpy(restoredId, rtcAlarm.id, sizeof(restoredId));
    restoredStartedAt = rtcAlarm.startedAt;
    logf("Kept FAN_STOP id %s from before restart (will reuse if fan is still stopped)", restoredId);
  } else {
    rtcClear();
  }
}

static void publishAlarm(const char *why);
static void publishStatus(const char *why);

static void startAlarm(AlarmType type, uint32_t now) {
  al.exists = true;
  al.active = true;
  al.type = type;
  al.startMs = now;
  al.clearedAt = 0;
  if (type == AT_FAN_STOP && restoredValid) {
    strlcpy(al.id, restoredId, sizeof(al.id));  // ข้อ 5.5: ใช้ id เดิม
    al.startedAt = restoredStartedAt;
    restoredValid = false;
    logf("ALARM FAN_STOP active (reused id %s)", al.id);
  } else {
    snprintf(al.id, sizeof(al.id), "b%lu-%lu", (unsigned long)bootCount, (unsigned long)++alarmCounter);
    al.startedAt = epochNow();
    logf("ALARM %s active, id %s", type == AT_TEST ? "TEST" : "FAN_STOP", al.id);
  }
  if (type == AT_FAN_STOP) rtcSave();
  publishAlarm("started");
}

static void clearAlarm(const char *why, uint32_t now) {
  if (!al.active) return;
  al.active = false;
  al.clearMs = now;
  al.clearedAt = epochNow();
  if (al.type == AT_FAN_STOP) rtcClear();
  logf("ALARM %s %s cleared (%s)", al.type == AT_TEST ? "TEST" : "FAN_STOP", al.id, why);
  publishAlarm("cleared");
}

// เรียกทุกรอบ loop: debounce → สร้าง/ปิด alarm
static void alarmLoop(uint32_t now) {
  bool a = rawA(), b = rawB();
  bool aChanged = dbA.update(a, now, A_ON_MS, A_OFF_MS);
  bool bChanged = dbB.update(b, now, B_DEBOUNCE_MS, B_DEBOUNCE_MS);
  if (bChanged) logf("GPIO%d sirenOn -> %d", PIN_B, sirenOn());

  // ข้อ 5.5: ตอนบูตพัดลมไม่ได้ดับ (ไม่มีไฟต่อเนื่อง 10 วิ) → ทิ้ง id เดิม
  if (restoredValid && !a && !dbA.stable && now - dbA.since >= A_OFF_MS) {
    restoredValid = false;
    rtcClear();
    logf("Fan OK after restart -> dropped kept id %s", restoredId);
  }

  if (aChanged) {
    logf("GPIO%d fanFault -> %d", PIN_A, fanFault());
    if (fanFault()) {
      if (al.active && al.type == AT_TEST) clearAlarm("FAN_STOP takes over", now);  // v3
      startAlarm(AT_FAN_STOP, now);
    } else if (al.active && al.type == AT_FAN_STOP) {
      clearAlarm("fan signal gone for 10 s", now);
    }
  }

  if (al.active && al.type == AT_TEST && elapsedMs(al.startMs) >= TEST_TIMEOUT_MS) {
    clearAlarm("120 s timeout", now);
  }

  if (al.active && elapsedMs(lastAlarmPubMs) >= ALARM_PERIOD_MS) publishAlarm("repeat");
}

// ส่ง status ทันทีเมื่อค่าเหล่านี้เปลี่ยน (ข้อ 5.4 v3) และ alarm ซ้ำเมื่อ siren/switch/power เปลี่ยน (ข้อ 5.1)
struct Snapshot {
  bool fanFault, sirenOn, switchOff, battLow, powerOut;
  char alarmId[24];
};
static Snapshot lastSnap = {};

static void changeLoop() {
  Snapshot s = {};
  s.fanFault = fanFault();
  s.sirenOn = sirenOn();
  s.switchOff = switchOff();
  s.battLow = battLow;
  s.powerOut = powerOut;
  strlcpy(s.alarmId, activeAlarmId() ? activeAlarmId() : "", sizeof(s.alarmId));

  bool idSame = strcmp(s.alarmId, lastSnap.alarmId) == 0;
  bool alarmFieldsChanged = s.sirenOn != lastSnap.sirenOn || s.switchOff != lastSnap.switchOff ||
                            s.powerOut != lastSnap.powerOut;
  bool anyChanged = !idSame || alarmFieldsChanged || s.fanFault != lastSnap.fanFault || s.battLow != lastSnap.battLow;
  if (!anyChanged) return;

  if (al.active && idSame && alarmFieldsChanged) publishAlarm("values changed");  // alarm ก่อน status
  publishStatus("values changed");
  lastSnap = s;
}


// =====================================================================
// MQTT (esp-mqtt รันใน task ของตัวเอง → loop() ไม่ค้างตอนต่อ TLS)
// =====================================================================
static esp_mqtt_client_handle_t mqtt = nullptr;
static volatile bool     mqttConnected = false;
static volatile bool     mqttConnectedEvent = false;  // MQTT task ตั้ง, loop() เป็นคนจัดการ
static volatile uint32_t mqttLastAliveMs = 0;         // ครั้งล่าสุดที่ MQTT ทำงานได้จริง (connect/PUBACK/ได้ข้อมูล)
static volatile uint32_t mqttConnectCount = 0;
static volatile int      statusMsgId = -1;            // msg id ของ status ล่าสุด
static volatile bool     statusAcked = false;         // ได้ PUBACK ของ status ล่าสุดแล้ว

struct RxMsg {
  char topic[40];
  char data[512];
};
static QueueHandle_t rxQueue = nullptr;

static void onMqttEvent(void *, esp_event_base_t, int32_t eventId, void *eventData) {
  esp_mqtt_event_handle_t e = (esp_mqtt_event_handle_t)eventData;
  switch ((esp_mqtt_event_id_t)eventId) {
    case MQTT_EVENT_CONNECTED:
      // ตั้ง event ก่อน connected: ระหว่างที่ loop() ยังไม่ส่ง online → alarm → status
      // ข้อความอื่น (status รอบ 30 วิ ฯลฯ) จะถูกงดไว้ ลำดับจึงถูกเสมอ (ข้อ 5.4)
      mqttConnectedEvent = true;
      mqttConnected = true;
      mqttLastAliveMs = millis();
      mqttConnectCount = mqttConnectCount + 1;
      logf("MQTT connected (#%lu)", (unsigned long)mqttConnectCount);
      esp_mqtt_client_subscribe_single(e->client, T_CMD, 1);
      esp_mqtt_client_subscribe_single(e->client, T_ACK, 1);
      break;

    case MQTT_EVENT_DISCONNECTED:
      if (mqttConnected) logf("MQTT disconnected");
      mqttConnected = false;
      break;

    case MQTT_EVENT_PUBLISHED:  // broker ตอบ PUBACK ของ QoS 1
      mqttLastAliveMs = millis();
      if (e->msg_id == statusMsgId) statusAcked = true;
      break;

    case MQTT_EVENT_DATA: {
      mqttLastAliveMs = millis();
      // ข้อความของเราเล็ก ถ้ามาเป็นชิ้นๆ (ใหญ่เกิน buffer) ให้ทิ้ง
      if (e->current_data_offset != 0 || e->data_len != e->total_data_len) break;
      static RxMsg m;  // ใช้เฉพาะใน MQTT task (ไม่กิน stack)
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
  cfg.broker.verification.certificate = ROOT_CA_PEM;  // ตรวจใบรับรองจริง (DigiCert Global Root G2)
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
// คืน msg id (< 0 = ไม่ได้ส่ง)
static int mqttPublish(const char *topic, const char *payload, bool retain) {
  if (!mqtt || !mqttConnected) {
    logf("PUB skipped (MQTT not connected): %s", topic);
    return -1;
  }
  int id = esp_mqtt_client_enqueue(mqtt, topic, payload, 0, 1, retain ? 1 : 0, true);
  logf("PUB %s %s%s", topic, payload, id < 0 ? "  <-- FAILED" : "");
  return id;
}


// =====================================================================
// ข้อความ status / alarm (PROTOCOL ข้อ 4.1, 4.2)
// =====================================================================
static uint32_t statusSeq = 0;
static uint32_t lastStatusMs = 0;

static void battString(char *out, size_t n) {
  snprintf(out, n, "%.2f", battV());
}

static void publishStatus(const char *why) {
  lastStatusMs = millis();
  if (!mqttConnected || mqttConnectedEvent) return;  // เพิ่งต่อติด: รอ onMqttConnectedInLoop()

  char battStr[12];
  battString(battStr, sizeof(battStr));

  StaticJsonDocument<512> doc;
  doc["v"] = 1;
  doc["ts"] = epochNow();
  doc["seq"] = ++statusSeq;
  doc["fanFault"] = fanFault();
  doc["sirenOn"] = sirenOn();
  doc["switchOff"] = switchOff();
  doc["batt"] = serialized(battStr);  // ทศนิยม 2 ตำแหน่งพอดี
  doc["battLow"] = battLow;
  doc["powerLikelyOut"] = powerOut;
  const char *aid = activeAlarmId();
  if (aid) doc["alarmId"] = aid;
  else     doc["alarmId"] = nullptr;
  doc["rssi"] = WiFi.RSSI();
  doc["uptime"] = uptimeSec();
  doc["fw"] = FW_VERSION;

  char buf[400];
  serializeJson(doc, buf, sizeof(buf));
  logf("status (%s)", why);
  statusMsgId = -2;  // กัน PUBACK ของ status ก่อนหน้ามาถูกนับเป็นของรอบนี้
  statusAcked = false;
  statusMsgId = mqttPublish(T_STATUS, buf, true);
}

static void publishAlarm(const char *why) {
  lastAlarmPubMs = millis();
  if (!al.exists || !mqttConnected || mqttConnectedEvent) return;

  fillEpoch(al.startedAt, al.startMs);
  if (!al.active) fillEpoch(al.clearedAt, al.clearMs);
  if (al.active && al.type == AT_FAN_STOP) rtcSave();  // startedAt อาจเพิ่งได้ค่า

  char battStr[12];
  battString(battStr, sizeof(battStr));

  StaticJsonDocument<384> doc;
  doc["v"] = 1;
  doc["id"] = al.id;
  doc["type"] = al.type == AT_TEST ? "TEST" : "FAN_STOP";
  doc["state"] = al.active ? "active" : "cleared";
  doc["startedAt"] = al.startedAt;
  if (al.active) doc["clearedAt"] = nullptr;
  else           doc["clearedAt"] = al.clearedAt;
  doc["sirenOn"] = sirenOn();
  doc["switchOff"] = switchOff();
  doc["powerLikelyOut"] = powerOut;
  doc["batt"] = serialized(battStr);

  char buf[320];
  serializeJson(doc, buf, sizeof(buf));
  logf("alarm (%s)", why);
  mqttPublish(T_ALARM, buf, true);
}

// เรียกจาก loop() หลัง MQTT connect สำเร็จ (ข้อ 3.1, 5.4): online → alarm ล่าสุด → status
static void onMqttConnectedInLoop() {
  mqttPublish(T_ONLINE, "online", true);
  publishAlarm("after connect");
  publishStatus("after connect");
}


// =====================================================================
// OTA (PROTOCOL ข้อ 4.5) — ดาวน์โหลดใน task แยก loop() ยังตรวจพัดลมต่อ
// =====================================================================
enum OtaState : uint8_t { OTA_IDLE, OTA_DOWNLOADING, OTA_READY, OTA_FLUSHING };
static volatile OtaState otaState = OTA_IDLE;
static volatile bool otaAbort = false;        // loop() ตั้งเมื่อพัดลมดับ
static volatile bool otaTaskOk = false;
static volatile bool otaTaskDone = false;
static char otaUrl[256], otaSha[65], otaVersion[16];
static const esp_partition_t *otaPartition = nullptr;
static uint32_t otaFlushDeadline = 0;

static bool otaPendingVerify = false;  // เฟิร์มแวร์นี้เพิ่งอัปเดต รอยืนยันว่าใช้ได้
static uint32_t otaBootMs = 0;

// ให้ core ไม่ยืนยันเฟิร์มแวร์ใหม่เองตอนบูต — เรายืนยันเองเมื่อได้ PUBACK ของ status (ข้อย่อย 5)
extern "C" bool verifyRollbackLater() {
  return true;
}

static bool isHex64(const char *s) {
  if (strlen(s) != 64) return false;
  for (int i = 0; i < 64; i++) {
    char c = s[i];
    if (!((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f'))) return false;
  }
  return true;
}

static void otaTask(void *) {
  bool ok = false;
  esp_ota_handle_t ota = 0;
  bool otaBegun = false;
  uint8_t *buf = (uint8_t *)malloc(4096);
  mbedtls_sha256_context sha;
  mbedtls_sha256_init(&sha);
  mbedtls_sha256_starts(&sha, 0);
  size_t total = 0;

  esp_http_client_config_t c = {};
  c.url = otaUrl;
  c.crt_bundle_attach = esp_crt_bundle_attach;  // ตรวจใบรับรองจริงด้วย CA bundle ในตัว
  c.timeout_ms = 15000;
  c.buffer_size = 2048;
  c.buffer_size_tx = 1024;
  esp_http_client_handle_t http = esp_http_client_init(&c);

  do {
    if (!buf || !http) { logf("OTA: out of memory"); break; }
    otaPartition = esp_ota_get_next_update_partition(nullptr);
    if (!otaPartition) { logf("OTA: no OTA partition (check Partition Scheme)"); break; }

    // เปิด URL ตาม redirect ได้สูงสุด 5 ครั้ง (เช่น ลิงก์ GitHub Release)
    int status = 0;
    int64_t len = -1;
    bool opened = false;
    for (int hop = 0; hop < 6; hop++) {
      char cur[300];
      if (esp_http_client_get_url(http, cur, sizeof(cur)) != ESP_OK || strncmp(cur, "https://", 8) != 0) {
        logf("OTA: refusing non-https URL");
        break;
      }
      esp_err_t err = esp_http_client_open(http, 0);
      if (err != ESP_OK) { logf("OTA: connect failed (%s)", esp_err_to_name(err)); break; }
      len = esp_http_client_fetch_headers(http);
      status = esp_http_client_get_status_code(http);
      if (status == 301 || status == 302 || status == 303 || status == 307 || status == 308) {
        esp_http_client_flush_response(http, nullptr);
        esp_http_client_set_redirection(http);
        continue;
      }
      opened = true;
      break;
    }
    if (!opened) break;
    if (status != 200) { logf("OTA: HTTP status %d", status); break; }
    if (len > 0 && (uint64_t)len > otaPartition->size) { logf("OTA: file too big (%lld bytes)", len); break; }
    logf("OTA: downloading %lld bytes to %s", len, otaPartition->label);

    esp_err_t err = esp_ota_begin(otaPartition, OTA_WITH_SEQUENTIAL_WRITES, &ota);
    if (err != ESP_OK) { logf("OTA: begin failed (%s)", esp_err_to_name(err)); break; }
    otaBegun = true;

    bool failed = false;
    uint32_t lastLog = millis();
    while (true) {
      if (otaAbort) { logf("OTA: CANCELLED (fan signal on GPIO%d)", PIN_A); failed = true; break; }
      int n = esp_http_client_read(http, (char *)buf, 4096);
      if (n < 0) { logf("OTA: read error"); failed = true; break; }
      if (n == 0) {
        if (esp_http_client_is_complete_data_received(http)) break;
        logf("OTA: connection closed early");
        failed = true;
        break;
      }
      if (total + n > otaPartition->size) { logf("OTA: file too big"); failed = true; break; }
      mbedtls_sha256_update(&sha, buf, n);
      err = esp_ota_write(ota, buf, n);
      if (err != ESP_OK) { logf("OTA: write failed (%s)", esp_err_to_name(err)); failed = true; break; }
      total += n;
      if (millis() - lastLog > 3000) { lastLog = millis(); logf("OTA: %u bytes", (unsigned)total); }
    }
    if (failed) break;

    uint8_t digest[32];
    mbedtls_sha256_finish(&sha, digest);
    char hex[65];
    for (int i = 0; i < 32; i++) sprintf(hex + i * 2, "%02x", digest[i]);
    if (strcmp(hex, otaSha) != 0) {
      logf("OTA: SHA-256 MISMATCH\n  expected %s\n  got      %s", otaSha, hex);
      break;
    }
    err = esp_ota_end(ota);  // ตรวจรูปแบบไฟล์เฟิร์มแวร์ด้วย
    otaBegun = false;
    if (err != ESP_OK) { logf("OTA: image invalid (%s)", esp_err_to_name(err)); break; }
    logf("OTA: %u bytes OK, SHA-256 matches", (unsigned)total);
    ok = true;
  } while (false);

  if (otaBegun) esp_ota_abort(ota);  // ยกเลิก partition ใหม่ ใช้เฟิร์มแวร์เดิมต่อ (ข้อย่อย 3)
  if (http) esp_http_client_cleanup(http);
  mbedtls_sha256_free(&sha);
  free(buf);
  if (!ok) logf("OTA: FAILED — keeping current firmware %s", FW_VERSION);
  otaTaskOk = ok;
  otaTaskDone = true;
  vTaskDelete(nullptr);
}

static void handleOtaCmd(JsonDocument &doc) {
  const char *url = doc["url"] | "";
  const char *sha = doc["sha256"] | "";
  const char *ver = doc["version"] | "";
  if (otaState != OTA_IDLE)                 { logf("OTA rejected: already running"); return; }
  if (al.active && al.type == AT_FAN_STOP)  { logf("OTA rejected: FAN_STOP alarm active"); return; }
  if (strncmp(url, "https://", 8) != 0 || strlen(url) >= sizeof(otaUrl)) { logf("OTA rejected: url must be https:// (max 255 chars)"); return; }
  if (!isHex64(sha))                        { logf("OTA rejected: sha256 must be 64 lowercase hex"); return; }
  if (ver[0] == '\0' || strlen(ver) >= sizeof(otaVersion)) { logf("OTA rejected: bad version"); return; }
  if (strcmp(ver, FW_VERSION) == 0)         { logf("OTA rejected: version %s is already running", ver); return; }
  if (rawA())                               { logf("OTA rejected: fan signal on GPIO%d", PIN_A); return; }

  strlcpy(otaUrl, url, sizeof(otaUrl));
  strlcpy(otaSha, sha, sizeof(otaSha));
  strlcpy(otaVersion, ver, sizeof(otaVersion));
  otaAbort = false;
  otaTaskDone = false;
  otaTaskOk = false;
  otaState = OTA_DOWNLOADING;
  logf("OTA start: %s -> %s", FW_VERSION, otaVersion);
  if (xTaskCreatePinnedToCore(otaTask, "ota", 8192, nullptr, 1, nullptr, 0) != pdPASS) {
    logf("OTA: cannot start task");
    otaState = OTA_IDLE;
  }
}

static void restartNow(const char *why);

static void otaLoop(uint32_t now) {
  // ข้อย่อย 6 (v6): พัดลมดับ = GPIO32 เป็น LOW ทันที ไม่รอ debounce → ยกเลิก
  if (otaState != OTA_IDLE && rawA()) {
    if (otaState == OTA_DOWNLOADING) {
      otaAbort = true;
    } else {
      logf("OTA: CANCELLED before reboot (fan signal on GPIO%d) — keeping %s", PIN_A, FW_VERSION);
      otaState = OTA_IDLE;
      return;
    }
  }

  if (otaState == OTA_DOWNLOADING && otaTaskDone) {
    otaState = otaTaskOk && !otaAbort ? OTA_READY : OTA_IDLE;
  }

  if (otaState == OTA_READY) {
    if (al.active && al.type == AT_TEST) {
      // ข้อย่อย 4 (v6): ปิด TEST แล้วส่ง status ให้ broker ตอบรับก่อนรีบูต
      clearAlarm("firmware update", now);
      statusAcked = false;  // MQTT หลุดอยู่ → ไม่มี PUBACK → ยกเลิกหลัง 15 วิ
      publishStatus("before OTA reboot");
      lastSnap.alarmId[0] = '\0';
      otaFlushDeadline = now + OTA_FLUSH_TIMEOUT_MS;
      otaState = OTA_FLUSHING;
      return;
    }
    otaFlushDeadline = now;
    otaState = OTA_FLUSHING;
    statusAcked = true;  // ไม่มีอะไรต้องรอ
  }

  if (otaState == OTA_FLUSHING) {
    if (!statusAcked) {
      if ((int32_t)(now - otaFlushDeadline) < 0) return;
      logf("OTA: no PUBACK for TEST cleared/status within 15 s — update cancelled, keeping %s", FW_VERSION);
      otaState = OTA_IDLE;
      return;
    }
    esp_err_t err = esp_ota_set_boot_partition(otaPartition);
    if (err != ESP_OK) {
      logf("OTA: set boot partition failed (%s)", esp_err_to_name(err));
      otaState = OTA_IDLE;
      return;
    }
    char why[48];
    snprintf(why, sizeof(why), "firmware update %s -> %s", FW_VERSION, otaVersion);
    restartNow(why);
  }
}

// เฟิร์มแวร์ใหม่: ใช้ได้เมื่อได้ PUBACK ของ status ภายใน 5 นาที ไม่งั้น rollback (ข้อย่อย 5)
static void otaVerifySetup() {
  esp_ota_img_states_t st;
  if (esp_ota_get_state_partition(esp_ota_get_running_partition(), &st) == ESP_OK && st == ESP_OTA_IMG_PENDING_VERIFY) {
    otaPendingVerify = true;
    otaBootMs = millis();
    logf("New firmware %s is on trial: needs MQTT status PUBACK within 5 min or it rolls back", FW_VERSION);
  }
}

static void otaVerifyLoop(uint32_t now) {
  if (!otaPendingVerify) return;
  if (statusAcked && statusMsgId >= 0) {
    esp_ota_mark_app_valid_cancel_rollback();
    otaPendingVerify = false;
    logf("New firmware %s confirmed OK (status PUBACK received)", FW_VERSION);
  } else if (now - otaBootMs >= OTA_VERIFY_MS) {
    logf("New firmware %s not confirmed in 5 min -> ROLLBACK to previous firmware", FW_VERSION);
    Serial.flush();
    esp_ota_mark_app_invalid_rollback_and_reboot();
  }
}


// =====================================================================
// คำสั่งจากแอพ / ack (ข้อ 4.3, 4.4)
// =====================================================================
static void handleCmd(const char *data, uint32_t now) {
  StaticJsonDocument<768> doc;
  if (deserializeJson(doc, data)) { logf("cmd ignored: bad JSON"); return; }
  const char *cmd = doc["cmd"] | "";
  if (strcmp(cmd, "ping") == 0) {
    publishStatus("ping");
  } else if (strcmp(cmd, "test") == 0) {
    if (al.active && al.type == AT_FAN_STOP) {  // v3: ไม่สนใจ
      logf("cmd test ignored: FAN_STOP alarm active");
      return;
    }
    if (al.active && al.type == AT_TEST) clearAlarm("replaced by new test", now);  // v3
    startAlarm(AT_TEST, now);
  } else if (strcmp(cmd, "ota") == 0) {
    handleOtaCmd(doc);
  } else {
    logf("cmd ignored: unknown '%s'", cmd);
  }
}

static void handleAck(const char *data, uint32_t now) {
  StaticJsonDocument<384> doc;
  if (deserializeJson(doc, data)) { logf("ack ignored: bad JSON"); return; }
  const char *id = doc["alarmId"] | "";
  const char *by = doc["by"] | "?";
  logf("ack for %s by %s", id[0] ? id : "(none)", by);
  // ack ปิดได้เฉพาะ TEST (FAN_STOP ปิดเมื่อพัดลมกลับมาเท่านั้น)
  if (al.active && al.type == AT_TEST && strcmp(id, al.id) == 0) clearAlarm("acknowledged", now);
}

static void processRx(uint32_t now) {
  static RxMsg m;
  while (xQueueReceive(rxQueue, &m, 0) == pdTRUE) {
    logf("RX %s %s", m.topic, m.data);
    if (strcmp(m.topic, T_CMD) == 0) handleCmd(m.data, now);
    else if (strcmp(m.topic, T_ACK) == 0) handleAck(m.data, now);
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
  if (al.active && al.type == AT_FAN_STOP) rtcSave();  // ข้อ 5.5 (TEST ทิ้งไป)
  Serial.flush();
  delay(200);
  esp_restart();
}

static void healthLoop(uint32_t now) {
  // MQTT ไม่มีสัญญาณชีพ 10 นาที (ต่อไม่ได้ หรือต่อค้างแต่ส่งไม่ออก) → รีสตาร์ต
  (void)now;
  if (elapsedMs(mqttLastAliveMs) > MQTT_DEAD_RESTART_MS && otaState == OTA_IDLE) {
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

static const char *simStr(int8_t s) { return s < 0 ? "" : (s ? "(SIM on)" : "(SIM off)"); }

static void printStatusLine() {
  char ts[24];
  printTimeStr(ts, sizeof(ts));
  bool wifiOk = WiFi.status() == WL_CONNECTED;
  logf("WiFi=%s RSSI=%d MQTT=%s | GPIO%d=%s%s GPIO%d=%s%s | GPIO%d raw=%umV avg=%.0fmV batt=%.2fV%s | %s",
       wifiOk ? "OK" : "DOWN", wifiOk ? WiFi.RSSI() : 0, mqttConnected ? "up" : "down",
       PIN_A, digitalRead(PIN_A) ? "HIGH" : "LOW", simStr(simA),
       PIN_B, digitalRead(PIN_B) ? "HIGH" : "LOW", simStr(simB),
       PIN_BATT, (unsigned)analogReadMilliVolts(PIN_BATT), battAdcMv, battMeasured,
       (USE_SIM_BATT || simBatt >= 0) ? " (sending SIM 13.62)" : "", ts);
}

static void printFullStatus() {
  printStatusLine();
  logf("fw=%s boot#%lu up=%lus heap=%lu mqttConnects=%lu statusSeq=%lu",
       FW_VERSION, (unsigned long)bootCount, (unsigned long)uptimeSec(), (unsigned long)ESP.getFreeHeap(),
       (unsigned long)mqttConnectCount, (unsigned long)statusSeq);
  logf("fanFault=%d sirenOn=%d switchOff=%d batt=%.2f battLow=%d powerLikelyOut=%d",
       fanFault(), sirenOn(), switchOff(), battV(), battLow, powerOut);
  if (al.exists) {
    logf("alarm: id=%s type=%s state=%s", al.id, al.type == AT_TEST ? "TEST" : "FAN_STOP",
         al.active ? "active" : "cleared");
  } else {
    logf("alarm: none since boot");
  }
  const esp_partition_t *run = esp_ota_get_running_partition();
  logf("firmware slot=%s ota=%d trial=%d", run ? run->label : "?", otaState, otaPendingVerify);
}

static void handleCommand(char *cmd) {
  char what[8] = "", arg[12] = "";
  if (strcmp(cmd, "status") == 0) {
    printFullStatus();
  } else if (strcmp(cmd, "sim off") == 0) {
    simA = simB = -1;
    simBatt = -1;
    logf("simulation off — reading real pins");
  } else if (sscanf(cmd, "sim %7s %11s", what, arg) == 2) {
    int8_t v = strcmp(arg, "on") == 0 ? 1 : strcmp(arg, "off") == 0 ? 0 : -2;
    if (strcmp(what, "a") == 0 && v >= 0) simA = v;
    else if (strcmp(what, "b") == 0 && v >= 0) simB = v;
    else if (strcmp(what, "batt") == 0) simBatt = atof(arg);
    else { logf("usage: sim a on|off, sim b on|off, sim batt <volts>, sim off"); return; }
    logf("SIM: A=%s B=%s batt=%s", simA < 0 ? "real" : (simA ? "on" : "off"),
         simB < 0 ? "real" : (simB ? "on" : "off"), simBatt < 0 ? "real" : arg);
  } else if (cmd[0] != '\0') {
    logf("unknown command '%s' (try: status, sim a on|off, sim b on|off, sim batt 11.5, sim off)", cmd);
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

  // bootCount ใน NVS (ข้อ 4.2) — ถ้าไม่มีค่า (บอร์ดใหม่ หรือเพิ่งล้างแฟลช) เริ่มจากเลขสุ่ม 10000–99999
  // ไม่เริ่มที่ 1 เพราะ id จะซ้ำกับ alarm/ack เก่าที่ค้าง (retained) ใน broker → แอพอาจไม่ปลุก
  Preferences prefs;
  prefs.begin("farm", false);
  uint32_t prevBoot = prefs.getUInt("boot", 0);
  bool seeded = prevBoot == 0;
  bootCount = seeded ? 10000 + esp_random() % 90000 : prevBoot + 1;
  prefs.putUInt("boot", bootCount);
  prefs.end();

  esp_reset_reason_t why = esp_reset_reason();
  logf("=== Farm fan alarm fw %s, boot #%lu%s ===", FW_VERSION, (unsigned long)bootCount,
       seeded ? " (NVS was empty: new random start)" : "");
  logf("reset reason: %s (%d)", resetReasonStr(why), (int)why);
  {
    const esp_partition_t *run = esp_ota_get_running_partition();
    const esp_partition_t *boot = esp_ota_get_boot_partition();
    esp_ota_img_states_t ostate;
    const char *stateStr = "n/a (flashed by USB)";
    if (run && esp_ota_get_state_partition(run, &ostate) == ESP_OK) {
      stateStr = ostate == ESP_OTA_IMG_NEW ? "new" : ostate == ESP_OTA_IMG_PENDING_VERIFY ? "pending verify" :
                 ostate == ESP_OTA_IMG_VALID ? "valid" : ostate == ESP_OTA_IMG_INVALID ? "invalid" :
                 ostate == ESP_OTA_IMG_ABORTED ? "aborted" : "undefined";
    }
    logf("running partition: %s @0x%06lx (%lu KB), boot partition: %s, OTA state: %s",
         run ? run->label : "?", run ? (unsigned long)run->address : 0UL, run ? (unsigned long)(run->size / 1024) : 0UL,
         boot ? boot->label : "?", stateStr);
    logf("flash: %lu KB @ %lu MHz, free heap %lu", (unsigned long)(ESP.getFlashChipSize() / 1024),
         (unsigned long)(ESP.getFlashChipSpeed() / 1000000), (unsigned long)ESP.getFreeHeap());
  }
  if (strstr(WIFI_SSID, "YOUR_") || strstr(MQTT_HOST, "YOUR_") || strstr(MQTT_PASS, "YOUR_")) {
    logf("!!! secrets.h still has placeholder values — edit it and upload again !!!");
  }
  rtcLoadAtBoot(why);
  otaVerifySetup();

  pinMode(PIN_A, INPUT_PULLUP);
  pinMode(PIN_B, INPUT_PULLUP);
  analogSetPinAttenuation(PIN_BATT, ADC_11db);
  uint32_t now = millis();
  dbA.begin(rawA(), now);
  dbB.begin(rawB(), now);
  battSample();

  rxQueue = xQueueCreate(6, sizeof(RxMsg));
  watchdogStart();
  mqttLastAliveMs = millis();

  wifiStart();
  configTzTime("ICT-7", "pool.ntp.org", "time.google.com", "time.cloudflare.com");  // Asia/Bangkok (UTC+7)
}

void loop() {
  esp_task_wdt_reset();
  uint32_t now = millis();

  serialLoop();
  battLoop(now);
  alarmLoop(now);      // ตรวจพัดลมเสมอ แม้ไม่มีเน็ต
  wifiLoop(now);

  if (mqttConnectedEvent) {
    mqttConnectedEvent = false;
    onMqttConnectedInLoop();
  }
  processRx(now);
  otaLoop(now);
  changeLoop();

  if (mqttConnected && elapsedMs(lastStatusMs) >= STATUS_PERIOD_MS) {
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

  otaVerifyLoop(now);
  healthLoop(now);
  delay(10);
}
