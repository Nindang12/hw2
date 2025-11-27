# Hướng Dẫn Chi Tiết Hệ Thống Bãi Đỗ Xe với Spark Streaming

## 📋 Mục Lục

1. [Tổng Quan Hệ Thống](#tổng-quan-hệ-thống)
2. [Kiến Trúc và Luồng Dữ Liệu](#kiến-trúc-và-luồng-dữ-liệu)
3. [Cách Hoạt Động Chi Tiết](#cách-hoạt-động-chi-tiết)
4. [Hướng Dẫn Cài Đặt](#hướng-dẫn-cài-đặt)
5. [Hướng Dẫn Chạy Hệ Thống](#hướng-dẫn-chạy-hệ-thống)
6. [Kiểm Tra và Monitoring](#kiểm-tra-và-monitoring)

---

## 🎯 Tổng Quan Hệ Thống

Hệ thống bãi đỗ xe sử dụng **Apache Spark 3.5.1** với **stateful processing** để xử lý streaming dữ liệu từ Kafka. Hệ thống mô phỏng và quản lý bãi đỗ xe với các tính năng:

- ✅ Mô phỏng các sự kiện đỗ xe (ENTERING, PARKED, MOVING, EXITING)
- ✅ Xử lý stateful theo `location` và `license_plate`
- ✅ Tính toán chi phí đỗ xe tự động (tầng thường vs VIP)
- ✅ Dashboard web real-time hiển thị trạng thái bãi đỗ
- ✅ Quản lý lịch sử và thanh toán

---

## 🏗️ Kiến Trúc và Luồng Dữ Liệu

### Sơ Đồ Kiến Trúc

```
┌─────────────────────────────────────────────────────────────┐
│                    KAFKA PRODUCER                            │
│              (parking_json_stream.py)                       │
│  - Mô phỏng các sự kiện đỗ xe                                │
│  - Tạo events: ENTERING, PARKED, MOVING, EXITING             │
│  - Gửi vào Kafka topic: parking-events                        │
└──────────────────────┬──────────────────────────────────────┘
                       │
                       ▼
┌─────────────────────────────────────────────────────────────┐
│                    KAFKA TOPIC                               │
│                  parking-events                              │
│  - Lưu trữ các events từ producer                            │
│  - Format: JSON với timestamp, location, license_plate,      │
│    status_code                                                │
└──────────────────────┬──────────────────────────────────────┘
                       │
                       ▼
┌─────────────────────────────────────────────────────────────┐
│              SPARK STRUCTURED STREAMING                       │
│        Tier1: parking_spark_tier1_state.py                  │
│        Tier2: parking_spark_tier2_billing.py                │
│                                                               │
│  ┌─────────────────────────────────────────────────────┐    │
│  │  1. Tier1 - Đọc stream từ Kafka                     │    │
│  │     - Parse JSON events                              │    │
│  │     - Filter dữ liệu hợp lệ                          │    │
│  │     - Cập nhật trạng thái realtime (state per xe)    │    │
│  │     - Output Kafka topic: parking-state              │    │
│  └──────────────────┬──────────────────────────────────┘    │
│                     │                                         │
│                     ▼                                         │
│  ┌─────────────────────────────────────────────────────┐    │
│  │  2. Tier2 - Tính toán chi phí                       │    │
│  │     - Đọc trạng thái từ parking-state               │    │
│  │     - Tính thời gian đỗ / chi phí theo block 10ph   │    │
│  │     - Tầng thường (A-E): 5,000 VND/10 phút           │    │
│  │     - Tầng VIP (F): 8,000 VND/10 phút                │    │
│  │     - Output Kafka topic: parking-processed          │    │
│  └─────────────────────────────────────────────────────┘    │
                       │
                       ▼
┌─────────────────────────────────────────────────────────────┐
│                    KAFKA TOPIC                               │
│                parking-processed                              │
│  - Dữ liệu đã được xử lý và tính toán                        │
│  - Format: JSON với đầy đủ thông tin (status, fee, duration) │
└──────────────────────┬──────────────────────────────────────┘
                       │
                       ▼
┌─────────────────────────────────────────────────────────────┐
│                  UI SERVICE                                  │
│            (parking_ui_service.py)                           │
│                                                               │
│  ┌─────────────────────────────────────────────────────┐    │
│  │  1. Kafka Consumer                                  │    │
│  │     - Consume từ parking-processed                  │    │
│  │     - Cập nhật state trong memory                   │    │
│  └──────────────────┬──────────────────────────────────┘    │
│                     │                                         │
│                     ▼                                         │
│  ┌─────────────────────────────────────────────────────┐    │
│  │  2. FastAPI Web Server                              │    │
│  │     - API endpoints: /state, /locations_free, etc.  │    │
│  │     - Dashboard HTML: http://localhost:8000         │    │
│  └─────────────────────────────────────────────────────┘    │
└─────────────────────────────────────────────────────────────┘
```

### Luồng Dữ Liệu Chi Tiết

1. **Producer** → Tạo events mô phỏng xe vào/ra bãi đỗ
2. **Kafka** → Lưu trữ events trong topic `parking-events`
3. **Spark Streaming** → Xử lý stateful, tính toán chi phí
4. **Kafka** → Lưu kết quả vào topic `parking-processed`
5. **UI Service** → Consume và hiển thị trên dashboard

---

## ⚙️ Cách Hoạt Động Chi Tiết

### 1. Kafka Producer (parking_json_stream.py)

**Chức năng:**
- Mô phỏng các sự kiện đỗ xe với nhiều xe đồng thời
- Tạo các events với trạng thái: ENTERING, PARKED, MOVING, EXITING
- Gửi events vào Kafka topic `parking-events`

**Dữ liệu gửi đi:**
```json
{
  "timestamp": "2024-01-01 12:00:00",
  "timestamp_unix": 1704096000,
  "license_plate": "29A-12345",
  "location": "F1",
  "status_code": "PARKED"
}
```

**Cấu hình:**
- 60 vị trí đỗ: A1-A10, B1-B10, ..., F1-F10 (F là VIP)
- 50 biển số xe khác nhau
- Thời gian đỗ: 1-5 phút (có thể cấu hình)
- Interval giữa các events: ~3 giây

### 2. Spark Structured Streaming (parking_spark_streaming.py)

#### Bước 1: Đọc Stream từ Kafka

```python
kafka_stream = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP) \
    .option("subscribe", KAFKA_TOPIC) \
    .load()
```

- Đọc từ topic `parking-events`
- Parse JSON từ Kafka value
- Filter dữ liệu hợp lệ

#### Bước 2: Stateful Processing

**Group By:**
- Nhóm theo `(location, license_plate)`
- Mỗi nhóm đại diện cho một xe tại một vị trí

**Window Processing:**
- Window: 30 giây
- Watermark: 10 phút (để xử lý late data)
- Aggregate: Lấy trạng thái mới nhất và thời gian đầu/cuối

**Theo dõi trạng thái:**
```
ENTERING → PARKED → MOVING → EXITING
   ↓         ↓         ↓         ↓
  Vào      Đã đỗ    Di chuyển   Ra
```

#### Bước 3: Tính Toán Chi Phí

**Logic tính phí:**
```python
# Chuyển giây → phút (làm tròn lên)
minutes = (parked_seconds + 59) // 60

# Chuyển phút → blocks 10 phút (làm tròn lên)
blocks = (minutes + 9) // 10

# Tính phí
if is_vip:  # Tầng F
    fee = blocks * 8000  # VND
else:  # Tầng A-E
    fee = blocks * 5000  # VND
```

**Ví dụ:**
- Xe đỗ 11 phút tại A1 (thường) → 2 blocks → 10,000 VND
- Xe đỗ 11 phút tại F1 (VIP) → 2 blocks → 16,000 VND

#### Bước 4: Output

**Console Output:**
- Hiển thị mỗi 10 giây
- Format table với đầy đủ thông tin

**Kafka Output:**
- Gửi vào topic `parking-processed`
- Format JSON với schema đầy đủ

**Output Schema:**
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

### 3. UI Service (parking_ui_service.py)

#### Kafka Consumer

- Consume từ topic `parking-processed`
- Parse JSON và cập nhật state trong memory
- Xử lý các trạng thái:
  - **ENTERING/PARKED/MOVING**: Cập nhật state
  - **EXITING**: Tạo pending payment

#### In-Memory State

```python
parking_state = {
    "F1": {
        "license_plate": "29A-12345",
        "status": "PARKED",
        "enter_unix": 1704096000,
        "parked_seconds": 600,
        "fee_vnd": 8000.0,
        "is_vip": True
    },
    ...
}
```

#### FastAPI Endpoints

- `GET /`: Dashboard HTML
- `GET /state`: Trạng thái tất cả vị trí
- `GET /locations_free`: Danh sách vị trí trống
- `GET /history`: Lịch sử đỗ xe
- `GET /payments_pending`: Thanh toán chờ xác nhận
- `POST /payments_confirm`: Xác nhận thanh toán

#### Dashboard Features

1. **Bảng vị trí đang có xe:**
   - Hiển thị tất cả xe đang đỗ
   - Thông tin: Vị trí, biển số, trạng thái, VIP, thời gian đỗ, phí

2. **Lịch sử đỗ xe:**
   - Xe đã rời bãi (status = LEFT)
   - Hiển thị tối đa 100 entries

3. **Chờ xác nhận thanh toán:**
   - Xe đã EXITING nhưng chưa xác nhận
   - Có nút "Xác nhận thanh toán"

4. **Sơ đồ bãi đỗ:**
   - Visual map với màu sắc:
     - 🔴 Đỏ: Có xe (occupied)
     - 🟢 Xanh: Trống (free)
     - ⚪ Xám: Không xác định

---

## 📦 Hướng Dẫn Cài Đặt

### Yêu Cầu Hệ Thống

- **Python**: 3.8+
- **Apache Spark**: 3.5.1
- **Kafka**: Đã cài đặt và chạy
- **Java**: 8+ (cho Spark)

### Cài Đặt Dependencies

```bash
# Cài đặt Python packages
pip install pyspark==3.5.1 kafka-python fastapi uvicorn

# Hoặc sử dụng requirements.txt
pip install -r requirements.txt
```

### Cấu Hình Kafka

Đảm bảo Kafka đang chạy và tạo các topics:

```bash
# Tạo topic cho events
kafka-topics.sh --create \
  --bootstrap-server localhost:9092 \
  --topic parking-events \
  --partitions 3 \
  --replication-factor 1

# Tạo topic cho processed data
kafka-topics.sh --create \
  --bootstrap-server localhost:9092 \
  --topic parking-processed \
  --partitions 3 \
  --replication-factor 1
```

### Cấu Hình Biến Môi Trường (Tùy chọn)

```bash
# Kafka
export KAFKA_BOOTSTRAP="192.168.1.7:9092"
export KAFKA_TOPIC="parking-events"
export KAFKA_OUTPUT_TOPIC="parking-processed"

# Spark
export SPARK_MASTER="local[*]"
export CHECKPOINT_LOCATION="./checkpoints/parking_streaming"

# Giá đỗ xe
export PRICE_PER_10MIN_BLOCK="5000"
export VIP_PRICE_PER_10MIN_BLOCK="8000"
```

---

## 🚀 Hướng Dẫn Chạy Hệ Thống

### Cách 1: Chạy Từng Component Riêng Lẻ

#### Terminal 1: Kafka Producer

```bash
# Chạy producer để tạo dữ liệu
python parking_json_stream.py
```

**Output mẫu:**
```
{'timestamp': '2024-01-01 12:00:00', 'timestamp_unix': 1704096000, 
 'license_plate': '29A-12345', 'location': 'F1', 'status_code': 'ENTERING'}
```

#### Terminal 2: Spark Streaming

```bash
# Cách 1: Sử dụng script
./run_spark_streaming.sh

# Cách 2: Chạy trực tiếp với spark-submit
spark-submit \
    --master local[*] \
    --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 \
    --conf "spark.sql.streaming.checkpointLocation=./checkpoints/parking_streaming" \
    parking_spark_streaming.py

# Cách 3: Chạy với Python (nếu đã cấu hình SPARK_HOME)
python parking_spark_streaming.py
```

**Output mẫu:**
```
Starting Spark Streaming from Kafka topic: parking-events
Bootstrap servers: 192.168.1.7:9092
Output topic: parking-processed
Spark Streaming started. Waiting for data...
```

#### Terminal 3: UI Service

```bash
# Cách 1: Sử dụng script
./run_ui_service.sh

# Cách 2: Chạy trực tiếp
python parking_ui_service.py
```

**Output mẫu:**
```
Starting Parking UI Service...
Kafka Bootstrap: 192.168.1.7:9092
Kafka Input Topic: parking-processed
Dashboard available at http://localhost:8000
```

### Cách 2: Chạy Tất Cả Cùng Lúc (Background)

```bash
# Terminal 1: Producer
python parking_json_stream.py &

# Terminal 2: Spark Streaming
./run_spark_streaming.sh &

# Terminal 3: UI Service
./run_ui_service.sh &
```

### Thứ Tự Chạy Khuyến Nghị

1. **Bước 1**: Đảm bảo Kafka đang chạy
   ```bash
   # Kiểm tra Kafka
   kafka-topics.sh --list --bootstrap-server localhost:9092
   ```

2. **Bước 2**: Chạy Spark Streaming (để sẵn sàng nhận dữ liệu)
   ```bash
   ./run_spark_streaming.sh
   ```

3. **Bước 3**: Chạy UI Service
   ```bash
   ./run_ui_service.sh
   ```

4. **Bước 4**: Chạy Producer (tạo dữ liệu)
   ```bash
   python parking_json_stream.py
   ```

5. **Bước 5**: Mở trình duyệt
   ```
   http://localhost:8000
   ```

---

## 🔍 Kiểm Tra và Monitoring

### Kiểm Tra Kafka Topics

```bash
# Xem danh sách topics
kafka-topics.sh --list --bootstrap-server localhost:9092

# Xem messages trong topic parking-events
kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic parking-events \
  --from-beginning

# Xem messages trong topic parking-processed
kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic parking-processed \
  --from-beginning
```

### Kiểm Tra Spark Streaming

- **Console Output**: Spark sẽ in ra console mỗi 10 giây
- **Checkpoint**: Kiểm tra thư mục `./checkpoints/parking_streaming`
- **Spark UI**: Truy cập `http://localhost:4040` (nếu chạy local)

### Kiểm Tra UI Service

- **Dashboard**: `http://localhost:8000`
- **API State**: `http://localhost:8000/state`
- **API Locations**: `http://localhost:8000/locations_free`
- **API History**: `http://localhost:8000/history`

### Logs và Debugging

**Producer Logs:**
- In ra console mỗi event được gửi

**Spark Logs:**
- Kiểm tra console output
- Xem Spark UI tại port 4040

**UI Service Logs:**
- In ra console khi nhận được messages từ Kafka
- FastAPI logs tự động

---

## 🐛 Troubleshooting

### Lỗi: Không kết nối được Kafka

**Nguyên nhân:**
- Kafka chưa chạy
- Sai địa chỉ bootstrap servers
- Firewall chặn

**Giải pháp:**
```bash
# Kiểm tra Kafka đang chạy
ps aux | grep kafka

# Test kết nối
telnet 192.168.1.7 9092

# Kiểm tra biến môi trường
echo $KAFKA_BOOTSTRAP
```

### Lỗi: Topic không tồn tại

**Giải pháp:**
```bash
# Tạo topic
kafka-topics.sh --create \
  --bootstrap-server localhost:9092 \
  --topic parking-events \
  --partitions 3 \
  --replication-factor 1
```

### Lỗi: Spark checkpoint schema mismatch

**Giải pháp:**
```bash
# Xóa checkpoint cũ
rm -rf ./checkpoints/parking_streaming

# Chạy lại Spark Streaming
```

### Lỗi: UI Service không nhận được dữ liệu

**Kiểm tra:**
1. Spark Streaming có đang chạy không?
2. Kafka topic `parking-processed` có dữ liệu không?
3. Consumer group có đúng không?

**Debug:**
```bash
# Xem messages trong parking-processed
kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic parking-processed \
  --from-beginning
```

---

## 📊 Performance và Tối Ưu

### Tuning Spark Streaming

- **Window Duration**: Giảm từ 30s xuống 10s để cập nhật nhanh hơn
- **Trigger Interval**: Tăng từ 10s lên 30s để giảm tải
- **Watermark**: Điều chỉnh theo độ trễ dữ liệu thực tế

### Scaling

- **Kafka Partitions**: Tăng số partitions để xử lý song song
- **Spark Partitions**: Tăng số executors cho Spark
- **UI Service**: Có thể chạy nhiều instances với load balancer

---

## 📝 Tóm Tắt

Hệ thống hoạt động theo luồng:

1. **Producer** tạo events → **Kafka** (`parking-events`)
2. **Spark Streaming** xử lý stateful → **Kafka** (`parking-processed`)
3. **UI Service** consume → **Dashboard** (http://localhost:8000)

**Để chạy hệ thống:**
1. Chạy Spark Streaming
2. Chạy UI Service
3. Chạy Producer
4. Mở browser tại http://localhost:8000

**Kết quả:**
- Dashboard hiển thị real-time trạng thái bãi đỗ
- Tự động tính toán chi phí
- Quản lý lịch sử và thanh toán

