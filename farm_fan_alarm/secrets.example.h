// ===== ไฟล์ตัวอย่างค่าลับ =====
// วิธีใช้: ก๊อปไฟล์นี้เป็น "secrets.h" (โฟลเดอร์เดียวกัน) แล้วกรอกค่าจริง
// secrets.h อยู่ใน .gitignore แล้ว — ห้าม commit ขึ้น git
#pragma once

// WiFi ของเราเตอร์ซิม 4G (ESP32 ใช้ได้เฉพาะคลื่น 2.4 GHz)
#define WIFI_SSID "YOUR_WIFI_NAME"
#define WIFI_PASS "YOUR_WIFI_PASSWORD"

// HiveMQ Cloud: หน้า Overview ของ cluster → "Cluster URL" (ไม่ต้องใส่ https:// หรือพอร์ต)
// ตัวอย่าง: "abcdef0123456789.s1.eu.hivemq.cloud"
#define MQTT_HOST "YOUR_CLUSTER.s1.eu.hivemq.cloud"

// HiveMQ Cloud: หน้า Access Management → ผู้ใช้ของบอร์ด (ตาม PROTOCOL คือ esp32-farm)
#define MQTT_USER "esp32-farm"
#define MQTT_PASS "YOUR_MQTT_PASSWORD"
