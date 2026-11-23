// ชนิดข้อมูลที่ใช้เป็นพารามิเตอร์ของฟังก์ชัน
// (ต้องอยู่ในไฟล์ .h เพราะ Arduino IDE สร้าง prototype ของฟังก์ชันไว้บนสุดของ .ino)
#pragma once
#include <stdint.h>

enum AlarmType : uint8_t { AT_FAN_STOP, AT_TEST };

// id ของ FAN_STOP ที่เก็บใน RTC memory ให้รอดการรีสตาร์ตด้วยซอฟต์แวร์ (PROTOCOL ข้อ 5.5)
struct RtcAlarm {
  uint32_t magic;
  char id[24];
  uint32_t startedAt;
  uint32_t check;
};
