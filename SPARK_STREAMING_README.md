# Hệ thống Bãi Đỗ Xe với Spark Streaming

Hệ thống xử lý streaming dữ liệu bãi đỗ xe sử dụng Apache Spark 3.5.1 với stateful processing.

## Kiến trúc hệ thống

```
Kafka Producer (parking_json_stream.py)
    ↓
Kafka Topic: parking-events
    ↓
Spark Structured Streaming - Tier1 (parking_spark_tier1_state.py)
    ├─ Cập nhật trạng thái realtime theo (location, license_plate)
    ├─ Xác định trạng thái: ENTERING / PARKED / MOVING / EXITING
    └─ Output Kafka Topic: parking-state
            ↓
Spark Structured Streaming - Tier2 (parking_spark_tier2_billing.py)
    ├─ Đọc trạng thái từ parking-state
    ├─ Tính toán chi phí đỗ xe
    │   ├─ Tầng thường: 5,000 VND/10 phút
    │   └─ Tầng VIP (F): 8,000 VND/10 phút
    └─ Output
        ├─ Console (debug)
        └─ Kafka Topic: parking-processed (cho UI)
            ↓
Parking UI Service (parking_ui_service.py)
    ├─ Consume từ Kafka
    ├─ Cập nhật state trong memory
    └─ Web Dashboard (FastAPI)
        └─ http://localhost:8000
```

## Cấu trúc file

- `parking_json_stream.py`: Kafka producer mô phỏng sự kiện
- `parking_spark_tier1_state.py`: Spark Streaming Tier1 – cập nhật trạng thái realtime
- `parking_spark_tier2_billing.py`: Spark Streaming Tier2 – tính thời gian đỗ và chi phí
- `parking_spark_config.py`: Cấu hình và helper functions (nếu dùng chung)
- `parking_ui_service.py`: UI Service consume từ Spark output và hiển thị dashboard
- `run_ui_service.sh`: Script để chạy UI service

## Cài đặt

### Yêu cầu

- Python 3.8+
- Apache Spark 3.5.1
- Kafka (đã chạy và có topic `parking-events`)
- PySpark với Kafka connector

### Cài đặt dependencies

```bash
pip install pyspark==3.5.1 kafka-python fastapi uvicorn
```

## Cấu hình

Các biến môi trường có thể được set:

```bash
# Kafka
export KAFKA_BOOTSTRAP="192.168.1.7:9092"
export KAFKA_TOPIC="parking-events"
export KAFKA_OUTPUT_TOPIC="parking-processed"

# Spark
export SPARK_MASTER="local[*]"
export CHECKPOINT_LOCATION="./checkpoints"

# Giá đỗ xe
export PRICE_PER_10MIN_BLOCK="5000"      # VND cho tầng thường
export VIP_PRICE_PER_10MIN_BLOCK="8000"  # VND cho tầng VIP (F)
```

## Chạy hệ thống

### 1. Chạy Kafka Producer (tạo dữ liệu)

```bash
python parking_json_stream.py
```

### 2. Chạy Spark Streaming – Tier1 (state)

```bash
spark-submit \
    --master local[*] \
    --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 \
    parking_spark_tier1_state.py
```

Hoặc:

```bash
python parking_spark_tier1_state.py
```

### 3. Chạy Spark Streaming – Tier2 (billing)

```bash
spark-submit \
    --master local[*] \
    --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 \
    parking_spark_tier2_billing.py
```

Hoặc:

```bash
python parking_spark_tier2_billing.py
```

### 4. Chạy UI Service

**Cách 1: Sử dụng script**

```bash
./run_ui_service.sh
```

**Cách 2: Chạy trực tiếp**

```bash
python parking_ui_service.py
```

Sau khi chạy, mở trình duyệt và truy cập: **http://localhost:8000**

## Xử lý Stateful

Hệ thống sử dụng stateful processing với các đặc điểm:

1. **Group By**: `location` và `license_plate`
2. **Window**: 30 giây với watermark 10 phút
3. **Theo dõi trạng thái**:
   - ENTERING: Xe đang vào
   - PARKED: Xe đã đỗ
   - MOVING: Xe đang di chuyển
   - EXITING: Xe đang ra

4. **Tính toán**:
   - Thời gian đỗ (từ khi ENTERING/PARKED)
   - Chi phí đỗ xe (theo block 10 phút)
   - Trạng thái bãi đỗ (occupied/empty)

## Output Schema

Dữ liệu output có cấu trúc:

```json
{
  "timestamp": "2024-01-01 12:00:00",
  "location": "F1",
  "license_plate": "29A-12345",
  "status": "PARKED",
  "is_occupied": true,
  "parked_duration_seconds": 600,
  "parked_duration_minutes": 10.0,
  "is_vip": true,
  "price_per_block": 8000.0,
  "total_fee_vnd": 8000.0,
  "processed_at": "2024-01-01 12:00:00"
}
```

## Tính toán chi phí

- **Tầng thường (A-E)**: 5,000 VND mỗi block 10 phút
- **Tầng VIP (F)**: 8,000 VND mỗi block 10 phút
- Làm tròn lên: Ví dụ 11 phút = 2 blocks

## UI Integration

Dữ liệu đã xử lý được gửi đến Kafka topic `parking-processed` (hoặc tên topic được cấu hình).

UI Service (`parking_ui_service.py`) consume từ topic này và cung cấp:

### Dashboard Features:
- **Vị trí đang có xe**: Hiển thị tất cả xe đang đỗ với thông tin chi tiết
- **Lịch sử đỗ xe**: Xe đã rời bãi
- **Chờ xác nhận thanh toán**: Xe đã EXITING, chờ xác nhận
- **Sơ đồ bãi đỗ**: Visual map với màu sắc (đỏ = có xe, xanh = trống)
- **Tính toán chi phí**: Tự động tính theo thời gian đỗ và loại tầng

### API Endpoints:
- `GET /`: Dashboard HTML
- `GET /state`: Trạng thái hiện tại tất cả vị trí
- `GET /locations_free`: Danh sách vị trí trống
- `GET /history`: Lịch sử đỗ xe
- `GET /payments_pending`: Thanh toán chờ xác nhận
- `POST /payments_confirm`: Xác nhận thanh toán

## Troubleshooting

### Lỗi kết nối Kafka

Kiểm tra:
- Kafka đang chạy
- Đúng địa chỉ bootstrap servers
- Topic đã được tạo

### Lỗi checkpoint

Xóa checkpoint cũ nếu có lỗi schema:
```bash
rm -rf ./checkpoints/parking_streaming
```

### Lỗi package không tìm thấy

Đảm bảo đã thêm `--packages` khi chạy spark-submit:
```bash
--packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1
```

## Monitoring

- Console output: Hiển thị mỗi 10 giây
- Kafka output: Gửi đến topic `parking-processed`
- Checkpoint: Lưu state để recovery khi restart

## Performance Tuning

Có thể điều chỉnh:
- Window duration: Giảm để cập nhật nhanh hơn
- Trigger interval: Tăng để giảm tải
- Watermark: Điều chỉnh theo độ trễ dữ liệu

