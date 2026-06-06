#include <Arduino.h>
#include <WiFi.h>
#include <DNSServer.h>
#include <ESPAsyncWebServer.h>
#include <ESPAsyncWiFiManager.h>
#include <WiFiClientSecure.h>
#include <PubSubClient.h>
#include <ArduinoJson.h>
#include "esp_camera.h"
#include "HX711.h"
#include <Wire.h>
#include <Adafruit_GFX.h>
#include <Adafruit_SSD1306.h>
#include "freertos/FreeRTOS.h"
#include "freertos/task.h"
#include "freertos/queue.h"
#include "freertos/event_groups.h"
#include "freertos/semphr.h"
// #define WIFI_SSID           "Cherish Coffee 2.4G"
// #define WIFI_PASS           "camonquykhach"
//#define WIFI_SSID           "TRAM 247 STUDY CAFE & WORKSPACE"
//#define WIFI_PASS           "tramloveyou"
//#define WIFI_SSID           "Not Free"
//#define WIFI_PASS           "0905652512"
#define SERVER_HOST         "smart-food-be.onrender.com"
#define SERVER_PORT         443
#define DEVICE_ID           "esp32_kitchen_02"

#define MQTT_HOST           "j12c29ae.ala.asia-southeast1.emqxsl.com"
#define MQTT_PORT           8883
#define MQTT_USER           "smartfood"
#define MQTT_PASS           "123456"
#define MQTT_TOPIC_RESULT   "smart-food/device/esp32_kitchen_02/scan/result"
#define MQTT_TOPIC_HEARTBEAT "smart-food/device/esp32_kitchen_02/status/heartbeat"

// ============================================================
//  CHÂN PHẦN CỨNG
// ============================================================
#define I2C_SDA     13
#define I2C_SCL     14
#define HX_DT        2
#define HX_SCK      15

// === [CHỈ THÊM] CHÂN NÚT NHẤN (CHÂN 12) ===
#define BUTTON_TARE_PIN 12
// ==========================================
#define BUZZER_PIN 4

// Camera AI-Thinker ESP32-CAM
#define PWDN_GPIO_NUM   32
#define RESET_GPIO_NUM  -1
#define XCLK_GPIO_NUM    0
#define SIOD_GPIO_NUM   26
#define SIOC_GPIO_NUM   27
#define Y9_GPIO_NUM     35
#define Y8_GPIO_NUM     34
#define Y7_GPIO_NUM     39
#define Y6_GPIO_NUM     36
#define Y5_GPIO_NUM     21
#define Y4_GPIO_NUM     19
#define Y3_GPIO_NUM     18
#define Y2_GPIO_NUM      5
#define VSYNC_GPIO_NUM  25
#define HREF_GPIO_NUM   23
#define PCLK_GPIO_NUM   22

// ============================================================
//  TUNABLE PARAMETERS
// ============================================================
#define CALIB_FACTOR        437.5f   // Chỉnh lại nếu cân sai
#define WEIGHT_THRESHOLD    2.0f     // gram — phát hiện có vật
#define WEIGHT_ZERO         0.5f     // gram — dưới này = rỗng
#define WEIGHT_RESEND_MIN   1.0f     // gram — thay đổi tối thiểu để gửi lại
#define DYNAMIC_THRESH_PCT  0.015f   // 1.5% cho dynamic threshold
#define STABLE_MS           2000     // ms chờ cân ổn định
#define ZERO_RESET_MS       1000     // ms giữ 0 trước khi reset IDLE
#define SCALE_SAMPLES       9        // số mẫu lọc median
#define CAMERA_WARMUP       5        // frame flush trước khi chụp
#define HTTPS_TIMEOUT_MS    20000    // ms timeout HTTPS
#define MQTT_RECONNECT_TRIES 3       // số lần thử reconnect MQTT
#define WIFI_CHECK_INTERVAL 5000     // ms giữa các lần check WiFi
#define MQTT_BUFFER_SIZE    1024     // bytes buffer MQTT

// FreeRTOS stack sizes 
#define STACK_DISPLAY   3072
#define STACK_MONITOR   3072
#define STACK_MQTT      6144
#define STACK_SCALE     4096
#define STACK_CAMERA    16384   

// HTTP multipart boundary
#define MULTIPART_BOUNDARY  "----ESP32SF2025"

// ============================================================
//  EVENT GROUP BITS
// ============================================================
#define EVT_WIFI_OK     (1 << 0)
#define EVT_MQTT_OK     (1 << 1)
#define EVT_SCALE_READY (1 << 2)

// ============================================================
//  STRUCT IPC — TRUYỀN QUA QUEUE
// ============================================================
struct WeightCapture { float weight; };

struct DisplayMsg {
    char    line1[32];
    char    line2[32];
    char    line3[40];
    uint8_t sz;
};

struct MqttResult {
    char name[64];
    int  calories;
    int  weightGram;
};

// ============================================================
//  BIẾN TOÀN CỤC
// ============================================================
static QueueHandle_t      weightQueue     = nullptr;
static QueueHandle_t      displayQueue    = nullptr;
static QueueHandle_t      mqttResultQueue = nullptr;
static EventGroupHandle_t sysEvents       = nullptr;
static SemaphoreHandle_t  i2cMutex        = nullptr;
static bool hasFoodResult = false;
volatile bool isUploading = false;
static MqttResult currentFood;
DNSServer dnsServer;
AsyncWebServer asyncServer(80);

static HX711            scale;
static Adafruit_SSD1306 oled(128, 64, &Wire, -1);

// === [CHỈ THÊM] BIẾN VÀ HÀM NGẮT NÚT NHẤN (ĐÃ CHỐNG DỘI PHÍM) ===
volatile bool flagTareRequested = false;
volatile uint32_t lastTareTime = 0; 


void IRAM_ATTR tareISR() {
    uint32_t currentTime = xTaskGetTickCountFromISR() * portTICK_PERIOD_MS;
    if (currentTime - lastTareTime > 1000) {
        // Đọc lại pin để lọc nhiễu ngắn (glitch < vài µs)
        if (digitalRead(BUTTON_TARE_PIN) == LOW) {
            flagTareRequested = true; 
            lastTareTime = currentTime; 
        }
    }
}
// ================================================================

// ============================================================
//  FORWARD DECLARATIONS
// ============================================================
static void    sendOled(const char* l1, const char* l2, const char* l3, uint8_t sz = 2);
static bool    wifiConnect();
static bool    mqttReconnect(PubSubClient& client, const char* clientId);
static bool    cameraInit();
static float   scaleRead();
static camera_fb_t* cameraCapture();
static bool    httpsEnsureConnected(WiFiClientSecure& client);
static bool    httpPost(WiFiClientSecure& client, const camera_fb_t* fb, float weight);

// ============================================================
//  HELPER: sendOled
// ============================================================
static void sendOled(const char* l1, const char* l2, const char* l3, uint8_t sz) {
    if (!displayQueue) return;
    DisplayMsg m = {};
    m.sz = sz;
    if (l1) strlcpy(m.line1, l1, sizeof(m.line1));
    if (l2) strlcpy(m.line2, l2, sizeof(m.line2));
    if (l3) strlcpy(m.line3, l3, sizeof(m.line3));
    xQueueSend(displayQueue, &m, 0);
}
static void oledBootLogo() {
    if (xSemaphoreTake(i2cMutex, pdMS_TO_TICKS(300)) == pdTRUE) {
        oled.clearDisplay();
        oled.setTextColor(WHITE);

        // Logo miếng thịt đơn giản
        oled.fillRoundRect(42, 8, 44, 24, 10, WHITE);
        oled.fillCircle(54, 18, 3, BLACK);
        oled.fillCircle(72, 18, 3, BLACK);

        oled.setTextSize(1);
        oled.setCursor(34, 42);
        oled.print("SMART FOOD");

        oled.display();
        xSemaphoreGive(i2cMutex);
    }
}

static void oledWifiConnecting() {
    if (xSemaphoreTake(i2cMutex, pdMS_TO_TICKS(300)) == pdTRUE) {
        oled.clearDisplay();
        oled.setTextColor(WHITE);

        oled.setTextSize(1);
        oled.setCursor(28, 12);
        oled.print("Dang ket noi");

        // icon wifi
        oled.drawCircle(64, 42, 18, WHITE);
        oled.drawCircle(64, 42, 11, WHITE);
        oled.drawCircle(64, 42, 4, WHITE);
        oled.fillCircle(64, 55, 2, WHITE);

        oled.display();
        xSemaphoreGive(i2cMutex);
    }
}

static void oledWifiDisconnected() {
    if (xSemaphoreTake(i2cMutex, pdMS_TO_TICKS(300)) == pdTRUE) {
        oled.clearDisplay();
        oled.setTextColor(WHITE);

        oled.setTextSize(1);
        oled.setCursor(22, 18);
        oled.print("WIFI BI NGAT");

        oled.drawLine(48, 44, 80, 20, WHITE);
        oled.drawCircle(64, 42, 16, WHITE);
        oled.drawCircle(64, 42, 9, WHITE);

        oled.display();
        xSemaphoreGive(i2cMutex);
    }
}

static void oledFoodNameScroll(const char* name, int weight, int kcal) {
    static int x = 128;
    static uint32_t lastMove = 0;

    int nameLen = strlen(name);
    int textWidth = nameLen * 12; // Chữ size 2 rộng khoảng 12px mỗi ký tự

    if (xSemaphoreTake(i2cMutex, pdMS_TO_TICKS(50)) == pdTRUE) {
        oled.clearDisplay();
        oled.setTextColor(WHITE);

        // --- 1. DÒNG DƯỚI CÙNG: Hiển thị Gam và Calo ---
        oled.setTextSize(1);
        oled.setCursor(0, 54);
        oled.printf("%dg  %d kcal", weight, kcal);

        // --- 2. DÒNG TRÊN: Hiển thị Tên món ăn ---
        oled.setTextSize(2);
        
        if (nameLen <= 10) {
            // NẾU TÊN NGẮN (<= 10 ký tự): Căn giữa màn hình, không chạy
            int startX = (128 - textWidth) / 2;
            if (startX < 0) startX = 0;
            oled.setCursor(startX, 18);
            oled.print(name);
        } else {
            // NẾU TÊN DÀI (> 10 ký tự): Cho chạy ngang (Scroll)
            if (millis() - lastMove > 40) { // Tốc độ chạy chữ 40ms
                lastMove = millis();
                x -= 3;
                if (x < -textWidth) x = 128; // Trôi hết thì lặp lại
            }
            oled.setCursor(x, 18);
            oled.print(name);
        }

        oled.display();
        xSemaphoreGive(i2cMutex);
    }
}
// ============================================================
//  HELPER: wifiConnect
// ============================================================
static bool wifiConnect() {
    AsyncWiFiManager wm(&asyncServer, &dnsServer);

    Serial.println("[WiFi] Dang ket noi...");

    bool ok = wm.autoConnect("SmartFood-Setup", "12345678");

    if (!ok) {
        Serial.println("[WiFi] Khong ket noi duoc");
        return false;
    }

    Serial.println("[WiFi] OK");
    Serial.println(WiFi.localIP());

    return true;
}
// ============================================================
//  HELPER: mqttReconnect
// ============================================================
static bool mqttReconnect(PubSubClient& client, const char* clientId) {
    for (int i = 0; i < MQTT_RECONNECT_TRIES; i++) {
        Serial.printf("[MQTT] Thử kết nối %d/%d...\n", i + 1, MQTT_RECONNECT_TRIES);
        if (client.connect(clientId, MQTT_USER, MQTT_PASS)) {
            client.subscribe(MQTT_TOPIC_RESULT);
            Serial.println("[MQTT] Kết nối OK ✓");
            return true;
        }
        Serial.printf("[MQTT] Thất bại rc=%d\n", client.state());
        vTaskDelay(pdMS_TO_TICKS(3000));
    }
    Serial.println("[MQTT] Hết lượt thử.");
    return false;
}

// ============================================================
//  HELPER: cameraInit
// ============================================================
static bool cameraInit() {
    camera_config_t cfg = {};
    cfg.ledc_channel = LEDC_CHANNEL_0;
    cfg.ledc_timer   = LEDC_TIMER_0;
    cfg.pin_d0 = Y2_GPIO_NUM;  cfg.pin_d1 = Y3_GPIO_NUM;
    cfg.pin_d2 = Y4_GPIO_NUM;  cfg.pin_d3 = Y5_GPIO_NUM;
    cfg.pin_d4 = Y6_GPIO_NUM;  cfg.pin_d5 = Y7_GPIO_NUM;
    cfg.pin_d6 = Y8_GPIO_NUM;  cfg.pin_d7 = Y9_GPIO_NUM;
    cfg.pin_xclk     = XCLK_GPIO_NUM;
    cfg.pin_pclk     = PCLK_GPIO_NUM;
    cfg.pin_vsync    = VSYNC_GPIO_NUM;
    cfg.pin_href     = HREF_GPIO_NUM;
    cfg.pin_sscb_sda = SIOD_GPIO_NUM;
    cfg.pin_sscb_scl = SIOC_GPIO_NUM;
    cfg.pin_pwdn     = PWDN_GPIO_NUM;
    cfg.pin_reset    = RESET_GPIO_NUM;
    cfg.xclk_freq_hz = 20000000;
    cfg.pixel_format = PIXFORMAT_JPEG;
    if (psramFound()) {
        cfg.frame_size   = FRAMESIZE_VGA;
        cfg.jpeg_quality = 12;
        cfg.fb_count     = 2;
    } else {
        cfg.frame_size   = FRAMESIZE_VGA;
        cfg.jpeg_quality = 15;
        cfg.fb_count     = 1;
    }
    esp_err_t err = esp_camera_init(&cfg);
    if (err != ESP_OK) {
        Serial.printf("[Camera] Init lỗi: 0x%x\n", err);
        return false;
    }
    Serial.println("[Camera] Init OK ✓");
    return true;
}

// ============================================================
//  HELPER: scaleRead
// ============================================================
static float scaleRead() {
    float s[SCALE_SAMPLES];
    for (int i = 0; i < SCALE_SAMPLES; i++) {
        uint32_t t0 = xTaskGetTickCount();
        while (!scale.is_ready()) {
            vTaskDelay(pdMS_TO_TICKS(1));
            if ((xTaskGetTickCount() - t0) * portTICK_PERIOD_MS > 300) break;
        }
        s[i] = scale.get_units(1);
    }
    for (int i = 0; i < SCALE_SAMPLES - 1; i++)
        for (int j = i + 1; j < SCALE_SAMPLES; j++)
            if (s[i] > s[j]) { float t = s[i]; s[i] = s[j]; s[j] = t; }
    float sum = 0;
    for (int i = 2; i <= 6; i++) sum += s[i];
    float v = sum / 5.0f;
    if (v < 0.0f) return 0.0f;
if (fabsf(v) < 0.5f) return 0.0f;

return v;
}

// ============================================================
//  HELPER: cameraCapture
// ============================================================
static camera_fb_t* cameraCapture() {
    for (int i = 0; i < CAMERA_WARMUP; i++) {
        camera_fb_t* stale = esp_camera_fb_get();
        if (stale) esp_camera_fb_return(stale);
        vTaskDelay(pdMS_TO_TICKS(40));
    }
    camera_fb_t* fb = esp_camera_fb_get();
    if (!fb || fb->len == 0) {
        Serial.printf("[Camera] Lỗi capture, heap: %u\n", esp_get_free_heap_size());
        if (fb) esp_camera_fb_return(fb);
        return nullptr;
    }
    Serial.printf("[Camera] Chụp OK: %u bytes (%ux%u)\n", fb->len, fb->width, fb->height);
    return fb;
}

// ============================================================
//  HELPER: httpsEnsureConnected
// ============================================================
static bool httpsEnsureConnected(WiFiClientSecure& client) {
    if (client.connected()) {
        Serial.println("[HTTPS] Keep-Alive ✓");
        return true;
    }
    client.setInsecure();
    client.setTimeout(HTTPS_TIMEOUT_MS / 1000);
    Serial.println("[HTTPS] SSL handshake...");
    uint32_t t0 = millis();
    if (!client.connect(SERVER_HOST, SERVER_PORT)) {
        Serial.printf("[HTTPS] Kết nối thất bại sau %ums\n", millis() - t0);
        client.stop();
        return false;
    }
    Serial.printf("[HTTPS] SSL OK sau %ums ✓\n", millis() - t0);
    return true;
}

// ============================================================
//  HELPER: httpPost
// ============================================================
static bool httpPost(WiFiClientSecure& client, const camera_fb_t* fb, float weight) {
    char p_device[128], p_weight[128], p_file[200], p_tail[64];

    int n_device = snprintf(p_device, sizeof(p_device),
        "--%s\r\nContent-Disposition: form-data; name=\"deviceUid\"\r\n\r\n%s\r\n",
        MULTIPART_BOUNDARY, DEVICE_ID);
    int n_weight = snprintf(p_weight, sizeof(p_weight),
        "--%s\r\nContent-Disposition: form-data; name=\"weight\"\r\n\r\n%.1f\r\n",
        MULTIPART_BOUNDARY, weight);
    int n_file = snprintf(p_file, sizeof(p_file),
        "--%s\r\nContent-Disposition: form-data; name=\"file\"; filename=\"scan.jpg\"\r\nContent-Type: image/jpeg\r\n\r\n",
        MULTIPART_BOUNDARY);
    int n_tail = snprintf(p_tail, sizeof(p_tail),
        "\r\n--%s--\r\n", MULTIPART_BOUNDARY);

    if (n_device >= (int)sizeof(p_device) || n_weight >= (int)sizeof(p_weight) ||
        n_file   >= (int)sizeof(p_file)   || n_tail   >= (int)sizeof(p_tail)) {
        Serial.println("[POST] Buffer multipart bị tràn!");
        return false;
    }

    uint32_t total = (uint32_t)(n_device + n_weight + n_file + fb->len + n_tail);

    char ct_header[80];
    snprintf(ct_header, sizeof(ct_header),
             "Content-Type: multipart/form-data; boundary=%s", MULTIPART_BOUNDARY);

    client.println("POST /v1/iot/scan HTTP/1.1");
    client.printf("Host: %s\r\n", SERVER_HOST);
    client.println("Connection: keep-alive");
    client.println(ct_header);
    client.printf("Content-Length: %u\r\n", total);
    client.println();

    client.write((const uint8_t*)p_device, n_device);
    client.write((const uint8_t*)p_weight, n_weight);
    client.write((const uint8_t*)p_file,   n_file);

    const size_t CHUNK = 1024;
    size_t sent = 0;
    while (sent < fb->len) {
        size_t chunk = min(CHUNK, fb->len - sent);
        size_t written = client.write(fb->buf + sent, chunk);
        if (written == 0) {
            Serial.printf("[POST] Mất kết nối khi gửi ảnh tại byte %u\n", sent);
            return false;
        }
        sent += written;
        vTaskDelay(pdMS_TO_TICKS(1));
    }
    client.write((const uint8_t*)p_tail, n_tail);

    Serial.printf("[POST] Gửi xong: %u bytes ảnh + overhead\n", (unsigned)fb->len);

    uint32_t deadline = millis() + HTTPS_TIMEOUT_MS;
    while (client.connected() && millis() < deadline) {
        if (!client.available()) { vTaskDelay(pdMS_TO_TICKS(10)); continue; }

        String statusLine = client.readStringUntil('\n');
        statusLine.trim();
        Serial.printf("[POST] Server: %s\n", statusLine.c_str());

        int code = 0;
        if (statusLine.startsWith("HTTP/")) {
            int sp = statusLine.indexOf(' ');
            if (sp > 0) code = statusLine.substring(sp + 1, sp + 4).toInt();
        }

        uint32_t flush_t = millis() + 2000;
        bool inBody = false;
        while (client.connected() && millis() < flush_t) {
            if (!client.available()) { vTaskDelay(pdMS_TO_TICKS(5)); continue; }
            String line = client.readStringUntil('\n');
            if (line == "\r" || line.length() <= 1) {
                if (inBody) break;
                inBody = true;
            }
        }

        if (code >= 200 && code < 300) return true;
        if (code >= 400) {
            Serial.printf("[POST] Server lỗi HTTP %d\n", code);
            client.stop();
            return false;
        }
        return (code > 0);
    }

    Serial.println("[POST] Timeout đọc response");
    client.stop();
    return false;
}

// ============================================================
//  TASK: DISPLAY  (Priority 1, Core 0)
// ============================================================
static void taskDisplay(void* pv) {
    DisplayMsg m;
    for (;;) {
        if (xQueueReceive(displayQueue, &m, pdMS_TO_TICKS(500)) == pdTRUE) {
            if (xSemaphoreTake(i2cMutex, pdMS_TO_TICKS(100)) == pdTRUE) {
                oled.clearDisplay();
                oled.setTextColor(WHITE, BLACK);

                oled.setTextSize(1);
                oled.setCursor(0, 0);
                oled.print(m.line1);

                oled.setTextSize(m.sz);
                oled.setCursor(0, 18);
                oled.print(m.line2);

                if (m.line3[0] != '\0') {
                    oled.setTextSize(1);
                    oled.setCursor(0, 55);
                    oled.print(m.line3);
                }
                oled.display();
                xSemaphoreGive(i2cMutex);
            }
        }
    }
    vTaskDelete(nullptr);
}

// ============================================================
//  TASK: SYSTEM MONITOR  (Priority 1, Core 0)
// ============================================================
static void taskSystemMonitor(void* pv) {
    uint32_t failCount = 0;
    for (;;) {
        vTaskDelay(pdMS_TO_TICKS(WIFI_CHECK_INTERVAL));

        if (WiFi.status() != WL_CONNECTED) {
            xEventGroupClearBits(sysEvents, EVT_WIFI_OK);
            failCount++;
            Serial.printf("[Monitor] WiFi mất (lần %u)\n", failCount);
           oledWifiDisconnected();
vTaskDelay(pdMS_TO_TICKS(1000));
oledWifiConnecting();

            if (wifiConnect()) {
                failCount = 0;
                xEventGroupSetBits(sysEvents, EVT_WIFI_OK);
                Serial.printf("[Monitor] WiFi OK lại, IP: %s\n", WiFi.localIP().toString().c_str());
                sendOled("WIFI OK", "Da ket noi lai", "", 1);
            } else if (failCount >= 5) {
                Serial.println("[Monitor] Quá 5 lần thất bại → restart");
                sendOled("RESTART", "Loi WiFi lien tuc", "", 1);
                vTaskDelay(pdMS_TO_TICKS(2000));
                esp_restart();
            }
        } else {
            failCount = 0;
            xEventGroupSetBits(sysEvents, EVT_WIFI_OK);
        }

        Serial.printf("[Monitor] Heap: %u bytes\n", esp_get_free_heap_size());
    }
    vTaskDelete(nullptr);
}

// ============================================================
//  MQTT CALLBACK — ĐÃ ĐƯỢC CẬP NHẬT ĐỂ SỬA LỖI 0g
// ============================================================
static void onMqttMessage(char* topic, byte* payload, unsigned int len) {
    Serial.printf("[MQTT] Nhận %u bytes\n", len);

    // Tăng buffer lên 1024 để chứa đủ JSON dài (như hình mẫu có link Cloudinary)
    StaticJsonDocument<1024> doc;
    if (deserializeJson(doc, payload, len) != DeserializationError::Ok) {
        Serial.println("[MQTT] JSON lỗi");
        return;
    }

    MqttResult r = {};
    strlcpy(r.name, doc["ingredientName"] | "Unknown", sizeof(r.name));
    
    // Dùng .as<int>() an toàn hơn
    r.calories   = doc["calories"].as<int>();
    r.weightGram = doc["weight"].as<int>();

    // Đẩy kết quả vào Queue để taskScale xử lý hiển thị
    xQueueSend(mqttResultQueue, &r, 0);

    Serial.printf("[MQTT] %s | %dg | %d kcal\n", r.name, r.weightGram, r.calories);
}

// ============================================================
//  TASK: MQTT  (Priority 2, Core 0)
// ============================================================
// ============================================================
//  TASK: MQTT (ĐÃ TÍCH HỢP HEARTBEAT CHUẨN API)
// ============================================================
static void taskMqtt(void* pv) {
    WiFiClientSecure ssl;
    PubSubClient     mqtt(ssl);

    ssl.setInsecure();
    mqtt.setServer(MQTT_HOST, MQTT_PORT);
    mqtt.setCallback(onMqttMessage);
    mqtt.setBufferSize(MQTT_BUFFER_SIZE);

    char clientId[32];
    snprintf(clientId, sizeof(clientId), "ESP32-%08X", (unsigned)esp_random());

    xEventGroupWaitBits(sysEvents, EVT_WIFI_OK, pdFALSE, pdFALSE, portMAX_DELAY);

    uint32_t lastHeartbeatTime = 0; 
    const uint32_t HEARTBEAT_INTERVAL = 30000; // 30 giây gửi 1 lần

    for (;;) {
        if (WiFi.status() != WL_CONNECTED) {
            xEventGroupClearBits(sysEvents, EVT_MQTT_OK);
            vTaskDelay(pdMS_TO_TICKS(2000));
            continue;
        }
        if (!mqtt.connected()) {
            xEventGroupClearBits(sysEvents, EVT_MQTT_OK);
            if (mqttReconnect(mqtt, clientId)) {
                xEventGroupSetBits(sysEvents, EVT_MQTT_OK);
            } else {
                vTaskDelay(pdMS_TO_TICKS(5000));
                continue;
            }
        }
        
        mqtt.loop(); 

        // === GỬI HEARTBEAT ĐỊNH KỲ THEO ĐÚNG API TÀI LIỆU ===
        if (millis() - lastHeartbeatTime >= HEARTBEAT_INTERVAL) {
            lastHeartbeatTime = millis(); 

            if (mqtt.connected()) {
                StaticJsonDocument<256> hbDoc;
                
                // 1. Tạo cục JSON giống y hệt tài liệu
                hbDoc["deviceUid"]      = DEVICE_ID;     // "esp32_kitchen_02"
                hbDoc["batteryLevel"]   = 60;            // ESP32-CAM ko có chân đo pin, hardcode 60
                hbDoc["wifiSsid"]       = WiFi.SSID();   // Tên WiFi đang kết nối
                hbDoc["signalStrength"] = WiFi.RSSI();   // Cường độ sóng

                // Lấy giờ thực tế và format chuẩn ISO 8601 (VD: 2026-04-02T10:30:00.000Z)
                time_t now;
                time(&now);
                struct tm timeinfo;
                gmtime_r(&now, &timeinfo);
                char timeStr[30];
                strftime(timeStr, sizeof(timeStr), "%Y-%m-%dT%H:%M:%S.000Z", &timeinfo);
                hbDoc["timestamp"] = timeStr;

                // 2. Đóng gói JSON
                char hbBuffer[256];
                serializeJson(hbDoc, hbBuffer);

                // 3. Ném lên Topic của thiết bị 02
                mqtt.publish(MQTT_TOPIC_HEARTBEAT, hbBuffer);
                Serial.printf("[Heartbeat] ♥ Đã gửi lên %s: %s\n", MQTT_TOPIC_HEARTBEAT, hbBuffer);
            }
        }
        // =====================================================

        vTaskDelay(pdMS_TO_TICKS(10));
    }
    vTaskDelete(nullptr);
}

// ============================================================
//  TASK: SCALE  (Priority 3, Core 1)
//  FSM ĐÃ ĐƯỢC CẬP NHẬT: IDLE → LOADING → STABLE → SHOW_RESULT
// ============================================================
static void taskScale(void* pv) {
    enum State { IDLE, LOADING, STABLE, SHOW_RESULT } state = IDLE;

    float refW = 0, lastSentW = 0;
    uint32_t stableT = 0, zeroT = xTaskGetTickCount();

    xEventGroupWaitBits(sysEvents, EVT_WIFI_OK, pdFALSE, pdFALSE, portMAX_DELAY);
    if (xSemaphoreTake(i2cMutex, pdMS_TO_TICKS(500)) == pdTRUE) {
        scale.tare();
        xSemaphoreGive(i2cMutex);
    }
    xEventGroupSetBits(sysEvents, EVT_SCALE_READY);
    sendOled("SAN SANG", "0.0 g", "", 2);
    Serial.println("[Scale] Tare xong, sẵn sàng ✓");

    for (;;) {
        // === [CHỈ THÊM] XỬ LÝ LỆNH TỪ CỜ NGẮT ===
        if (flagTareRequested) {
    flagTareRequested = false;
    // Xác nhận lại: pin phải đang LOW thật sự (không phải nhiễu)
    vTaskDelay(pdMS_TO_TICKS(20)); // chờ 20ms cho pin ổn định
    if (digitalRead(BUTTON_TARE_PIN) != LOW) {
        // Nhiễu giả — bỏ qua
        continue;
    }
    uint32_t holdTime = millis();
    bool isLongPress = false;

    while (digitalRead(BUTTON_TARE_PIN) == LOW) {
        vTaskDelay(pdMS_TO_TICKS(10));

        // Giữ 5 giây = reset WiFi
        if (millis() - holdTime > 5000) {

    Serial.println("[Scale] Bấm nút -> Đang trừ bì...");
            sendOled("RESET WIFI", "Dang reset...", "", 1);

            AsyncWiFiManager wm(&asyncServer, &dnsServer);
wm.resetSettings();

            delay(1000);

            ESP.restart();
            isLongPress = true;
            break;
        }
      
    }

  if (isLongPress) continue;
    xQueueReset(weightQueue);

    sendOled("TRU BI...", "Vui long cho", "", 2);

    scale.tare();

    refW = 0;
    lastSentW = 0;
    state = IDLE;
    zeroT = xTaskGetTickCount();

    Serial.println("[Scale] Trừ bì xong! (0.0 g)");
    sendOled("SAN SANG", "0.0 g", "", 2);

    vTaskDelay(pdMS_TO_TICKS(500));
    continue;
}
        
        // ========================================

        float w       = scaleRead();
        float dynTh   = fmaxf(1.0f, w * DYNAMIC_THRESH_PCT);

        // ĐỌC QUEUE TỪ MQTT: Nhận kết quả AI và hiển thị OLED
        // ĐỌC QUEUE TỪ MQTT: Nhận kết quả AI
        MqttResult r;
        if (xQueueReceive(mqttResultQueue, &r, 0) == pdTRUE) {
            currentFood = r;
            hasFoodResult = true;
            state = SHOW_RESULT; 
            isUploading = false; // Nhận được AI -> Tắt cờ Upload, nhả màn hình
        }

        if (fabsf(w - refW) > dynTh) { stableT = xTaskGetTickCount(); refW = w; }

        char buf[20];
        snprintf(buf, sizeof(buf), "%.1f g", w);

        // === KHIẾN OLED KHÔNG BỊ NHÁY: CHỈ VẼ CÂN NẶNG KHI KHÔNG UPLOAD ===
        if (!isUploading) {
            switch (state) {
                case IDLE:
                    sendOled("CAN NANG:", buf, "", 3);
                    if (w >= WEIGHT_THRESHOLD) {
                        state = LOADING;
                        stableT = xTaskGetTickCount();
                    }
                    break;

                case LOADING:
                    sendOled("DOI CHUT...", buf, "", 3);
                    if ((xTaskGetTickCount() - stableT) * portTICK_PERIOD_MS >= STABLE_MS) {
                        if (w >= WEIGHT_THRESHOLD && fabsf(w - lastSentW) >= WEIGHT_RESEND_MIN) {
                            WeightCapture wc = { .weight = w };
                            xQueueSend(weightQueue, &wc, 0);
                            lastSentW = w;
                            state = STABLE;
                        }
                    }
                    break;

                case STABLE:
                    // Đang ở bước này, Camera sẽ làm việc, Scale im lặng
                    break;

                case SHOW_RESULT:
                    if (fabsf(w - lastSentW) > dynTh && w >= WEIGHT_THRESHOLD) {
                        state = LOADING;
                        stableT = xTaskGetTickCount();
                    }
                    if (hasFoodResult) {
                        oledFoodNameScroll(currentFood.name, currentFood.weightGram, currentFood.calories);
                    }
                    break;
            }
        }

        // Thoát khỏi SHOW_RESULT và reset OLED khi nhấc đĩa thức ăn ra
        if (w < WEIGHT_ZERO) {
            if ((xTaskGetTickCount() - zeroT) * portTICK_PERIOD_MS >= ZERO_RESET_MS) {
                if (state != IDLE || lastSentW != 0.0f) {
                    lastSentW = 0; refW = 0; state = IDLE;
                    isUploading = false;   // Dọn dẹp cờ
                    hasFoodResult = false; // Dọn dẹp kết quả cũ
                    Serial.println("[Scale] Rỗng → IDLE");
                    sendOled("SAN SANG", "0.0 g", "", 2);
                }
            }
        } else {
            zeroT = xTaskGetTickCount();
        }
        vTaskDelay(pdMS_TO_TICKS(50)); // 20 Hz
    }
    vTaskDelete(nullptr);
}

// ============================================================
//  TASK: CAMERA + HTTP  (Priority 2, Core 1)
// ============================================================
static void taskCameraHttp(void* pv) {
    WiFiClientSecure httpsClient;
    WeightCapture wc;

    for (;;) {
        if (xQueueReceive(weightQueue, &wc, portMAX_DELAY) != pdTRUE) continue;

        isUploading = true;    // KHOÁ MÀN HÌNH: Ép taskScale không được đè chữ lên
        hasFoodResult = false; // Xóa kết quả chữ chạy cũ

        Serial.printf("\n[CamHTTP] === Pipeline bắt đầu: %.1f g ===\n", wc.weight);

        EventBits_t bits = xEventGroupWaitBits(sysEvents, EVT_WIFI_OK, pdFALSE, pdFALSE, pdMS_TO_TICKS(5000));
        if (!(bits & EVT_WIFI_OK)) {
            sendOled("LOI MANG", "Kiem tra WiFi", "", 1);
            isUploading = false;
            continue;
        }

        sendOled("--- TRANG THAI ---", "DANG CHUP ANH...", "", 1);
        camera_fb_t* fb = cameraCapture();
        if (!fb) {
            sendOled("LOI CAMERA", "Hay thu lai", "", 1);
            isUploading = false;
            continue; 
        }
        digitalWrite(BUZZER_PIN, HIGH);
        vTaskDelay(pdMS_TO_TICKS(100));
        digitalWrite(BUZZER_PIN, LOW);
        
        bool ok2 = false, ok3 = false;

        sendOled("--- TRANG THAI ---", "KET NOI AI...", "", 1);
        ok2 = httpsEnsureConnected(httpsClient);
        if (!ok2) {
            sendOled("LOI KET NOI", "Server dang ban", "", 1);
            isUploading = false;
            goto cleanup;
        }

        sendOled("--- TRANG THAI ---", "DANG PHAN TICH...", "", 1);
        ok3 = httpPost(httpsClient, fb, wc.weight);
        if (ok3) {
            Serial.println("[CamHTTP] Gửi thành công ✓ — chờ MQTT...");
            sendOled("--- TRANG THAI ---", "CHO KET QUA...", "", 1);
            // KHÔNG set isUploading = false ở đây. 
            // Cứ để treo chữ "CHO KET QUA..." cho đến khi MQTT trả về (taskScale sẽ lo việc tắt)
        } else {
            Serial.println("[CamHTTP] Gửi thất bại");
            sendOled("LOI SERVER", "Thu lai sau...", "", 1);
            httpsClient.stop(); 
            isUploading = false;
        }

        cleanup:
        if (fb) {
            esp_camera_fb_return(fb);
            fb = nullptr;
            Serial.println("[CamHTTP] Frame buffer giải phóng ✓");
        }

        Serial.printf("[CamHTTP] === Pipeline kết thúc (ssl=%d post=%d) ===\n\n", ok2, ok3);
        vTaskDelay(pdMS_TO_TICKS(100));
    }
    vTaskDelete(nullptr);
}

// ============================================================
//  SETUP
// ============================================================
void setup() {
    Serial.begin(115200);
    delay(200);
    Serial.println("\n========================================");
    Serial.println("  SMART FOOD SCALE v2.0  (FreeRTOS)");
    Serial.println("========================================");

    // === [CHỈ THÊM] BẬT NGẮT CHO NÚT NHẤN TẠI ĐÂY ===
    pinMode(BUTTON_TARE_PIN, INPUT_PULLUP);
 attachInterrupt(digitalPinToInterrupt(BUTTON_TARE_PIN), tareISR, FALLING);
    // ================================================
    pinMode(BUZZER_PIN, OUTPUT);
    digitalWrite(BUZZER_PIN, LOW); // Tắt còi mặc định

    Wire.begin(I2C_SDA, I2C_SCL);
    if (oled.begin(SSD1306_SWITCHCAPVCC, 0x3C)) {

    oled.clearDisplay();
    oled.setTextColor(WHITE);

    // Logo miếng thịt
    oled.fillRoundRect(42, 8, 44, 24, 10, WHITE);
    oled.fillCircle(54, 18, 3, BLACK);
    oled.fillCircle(72, 18, 3, BLACK);

    // Text SMART FOOD
    oled.setTextSize(1);
    oled.setCursor(34, 42);
    oled.print("SMART FOOD");

    oled.display();

    delay(1500);

} else {
    Serial.println("[Setup] OLED không tìm thấy (tiếp tục)");
}
    scale.begin(HX_DT, HX_SCK);
    scale.set_scale(CALIB_FACTOR);
    scale.tare(); 

    if (!cameraInit()) {
        Serial.println("[Setup] Camera lỗi — kiểm tra kết nối phần cứng");
    }

    sysEvents       = xEventGroupCreate();
    i2cMutex        = xSemaphoreCreateMutex();
    weightQueue     = xQueueCreate(4, sizeof(WeightCapture));
    displayQueue    = xQueueCreate(8, sizeof(DisplayMsg));
    mqttResultQueue = xQueueCreate(2, sizeof(MqttResult));

    configASSERT(sysEvents       != nullptr);
    configASSERT(i2cMutex        != nullptr);
    configASSERT(weightQueue     != nullptr);
    configASSERT(displayQueue    != nullptr);
    configASSERT(mqttResultQueue != nullptr);

    WiFi.mode(WIFI_STA);
    WiFi.setAutoReconnect(false); 
    Serial.println("[Setup] Kết nối WiFi...");
    oledWifiConnecting();
    if (wifiConnect()) {
        xEventGroupSetBits(sysEvents, EVT_WIFI_OK);
        Serial.printf("[Setup] WiFi OK — IP: %s\n", WiFi.localIP().toString().c_str());
        configTime(0, 0, "pool.ntp.org", "time.nist.gov");
    } else {
        Serial.println("[Setup] WiFi thất bại lần đầu — taskMonitor sẽ retry");
    }

    xTaskCreatePinnedToCore(taskDisplay,       "Display",  STACK_DISPLAY,  nullptr, 1, nullptr, 0);
    xTaskCreatePinnedToCore(taskSystemMonitor, "Monitor",  STACK_MONITOR,  nullptr, 1, nullptr, 0);
    xTaskCreatePinnedToCore(taskMqtt,          "MQTT",     STACK_MQTT,     nullptr, 2, nullptr, 0);
    xTaskCreatePinnedToCore(taskScale,         "Scale",    STACK_SCALE,    nullptr, 3, nullptr, 1);
    xTaskCreatePinnedToCore(taskCameraHttp,    "CamHTTP",  STACK_CAMERA,   nullptr, 2, nullptr, 1);

    Serial.println("[Setup] Tất cả tasks khởi động ✓");
    Serial.println("[Setup] setup() xong — loop() sẽ idle\n");
}

// ============================================================
//  LOOP
// ============================================================
void loop() {
    vTaskDelay(pdMS_TO_TICKS(1000));
}
