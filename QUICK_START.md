# Quick Start Guide - Hệ Thống Bãi Đỗ Xe

## 🚀 Chạy Nhanh (3 Bước)

### Bước 1: Chạy Spark Streaming

```bash
./run_spark_streaming.sh
```

Hoặc:
```bash
spark-submit \
    --master local[*] \
    --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 \
    parking_spark_streaming.py
```

### Bước 2: Chạy UI Service

```bash
./run_ui_service.sh
```

Hoặc:
```bash
python parking_ui_service.py
```

### Bước 3: Chạy Producer và Mở Dashboard

```bash
# Terminal mới
python parking_json_stream.py
```

Mở trình duyệt: **http://localhost:8000**

---

## 📋 Luồng Hoạt Động

```
Producer → Kafka (parking-events) → Spark Streaming → Kafka (parking-processed) → UI Service → Dashboard
```

1. **Producer** (`parking_json_stream.py`): Tạo events mô phỏng xe vào/ra
2. **Spark Streaming** (`parking_spark_streaming.py`): 
   - Xử lý stateful theo location + license_plate
   - Tính toán chi phí (tầng F VIP: 8,000 VND/10 phút, tầng thường: 5,000 VND/10 phút)
3. **UI Service** (`parking_ui_service.py`): 
   - Consume từ Spark output
   - Hiển thị dashboard real-time

---

## ⚙️ Cấu Hình Nhanh

```bash
# Kafka
export KAFKA_BOOTSTRAP="192.168.1.7:9092"
export KAFKA_TOPIC="parking-events"
export KAFKA_OUTPUT_TOPIC="parking-processed"

# Giá đỗ xe
export PRICE_PER_10MIN_BLOCK="5000"
export VIP_PRICE_PER_10MIN_BLOCK="8000"
```

---

## 🔍 Kiểm Tra

- **Dashboard**: http://localhost:8000
- **API State**: http://localhost:8000/state
- **Kafka Topics**: 
  ```bash
  kafka-topics.sh --list --bootstrap-server localhost:9092
  ```

---

## 📚 Tài Liệu Chi Tiết

Xem file `HUONG_DAN_HE_THONG.md` để biết chi tiết về:
- Kiến trúc hệ thống
- Cách hoạt động từng component
- Troubleshooting
- Performance tuning

