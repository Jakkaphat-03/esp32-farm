// ===== ไฟล์ตัวอย่างค่าลับ =====
// วิธีใช้: ก๊อปไฟล์นี้เป็น "secrets.h" (โฟลเดอร์เดียวกัน) แล้วกรอกค่าจริง
// secrets.h อยู่ใน .gitignore แล้ว — ห้าม commit ขึ้น git
#pragma once

// WiFi ของเราเตอร์ซิม 4G (ESP32 ใช้ได้เฉพาะคลื่น 2.4 GHz)
#define WIFI_SSID "YOUR_WIFI_NAME"
#define WIFI_PASS "YOUR_WIFI_PASSWORD"

// EMQX Cloud Serverless: หน้า Deployment Overview → "Address" (ก๊อปเฉพาะชื่อโฮสต์
// ไม่ต้องใส่ mqtts:// หรือ :8883) ตัวอย่างรูปแบบ: "a1b2c3d4.ala.asia-southeast1.emqxsl.com"
#define MQTT_HOST "YOUR_DEPLOYMENT.ala.asia-southeast1.emqxsl.com"

// EMQX: หน้า Access Control → Authentication → ผู้ใช้ของบอร์ด (ตาม PROTOCOL คือ esp32-farm)
#define MQTT_USER "esp32-farm"
#define MQTT_PASS "YOUR_MQTT_PASSWORD"
