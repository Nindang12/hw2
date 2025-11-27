# parking_consumer_service.py
import time
import json
import threading
from math import ceil
from datetime import datetime
from fastapi import FastAPI
from fastapi.responses import JSONResponse, HTMLResponse
import uvicorn
import os
from kafka import KafkaProducer, KafkaConsumer
import uuid

# Spark configuration
USE_SPARK = os.getenv("USE_SPARK", "true").lower() == "true"
SPARK_MASTER = os.getenv("SPARK_MASTER", "spark://192.168.1.7:7077")

if USE_SPARK:
    from pyspark.sql import SparkSession
    from pyspark.sql.functions import col, from_json, struct, when, lit, udf
    from pyspark.sql.types import StructType, StructField, StringType, IntegerType, LongType, BooleanType
    from pyspark.sql import DataFrame
    import pyspark.sql.functions as F
else:
    from kafka import KafkaConsumer

# optional cassandra
USE_CASSANDRA = os.getenv("USE_CASSANDRA", "false").lower() == "true"
if USE_CASSANDRA:
    from cassandra.cluster import Cluster
    cluster = Cluster([os.getenv("CASSANDRA_HOST", "127.0.0.1")])
    session = cluster.connect()
    # ensure keyspace/tables created outside or add creation here

# Cấu hình giá
PRICE_PER_10MIN_BLOCK = int(os.getenv("PRICE_PER_10MIN_BLOCK", "5000"))  # VND thường
VIP_PRICE_PER_10MIN_BLOCK = int(os.getenv("VIP_PRICE_PER_10MIN_BLOCK", "8000"))  # VND VIP cao hơn

# Cấu hình danh sách vị trí và VIP (CSV)
PARKING_LOCATIONS = [s.strip() for s in os.getenv("PARKING_LOCATIONS", "").split(",") if s.strip()]
VIP_LOCATIONS = set([s.strip() for s in os.getenv("VIP_LOCATIONS", "").split(",") if s.strip()])
VIP_PREFIXES = set([s.strip().upper() for s in os.getenv("VIP_PREFIXES", "F").split(",") if s.strip()])

# In-memory state: { location: {license_plate, status, enter_unix, last_update_unix, parked_seconds, fee_vnd} }
parking_state = {}
state_lock = threading.Lock()
# In-memory history of finished parkings (only EXITING/LEFT)
parking_history = []
MAX_HISTORY = int(os.getenv("MAX_HISTORY", "2000"))
# In-memory pending payments waiting for confirmation
pending_payments = []

TOPIC = os.getenv("KAFKA_TOPIC", "parking-lot")  # Topic input từ producer
PARKING_REPORT_TOPIC = os.getenv("PARKING_REPORT_TOPIC", "parking-report")  # Topic từ Spark tầng 2
BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "192.168.1.7:9092")

# Spark session (lazy initialization)
spark_session = None

def is_vip_location(location: str) -> bool:
    if location in VIP_LOCATIONS:
        return True
    loc_up = (location or "").upper()
    for prefix in VIP_PREFIXES:
        if loc_up.startswith(prefix):
            return True
    return False


def price_per_block_for(location: str) -> int:
    return VIP_PRICE_PER_10MIN_BLOCK if is_vip_location(location) else PRICE_PER_10MIN_BLOCK


def compute_fee_seconds(seconds: int, unit_price: int) -> (int, int):
    """
    tính tiền theo block 10 phút
    seconds -> minutes, blocks, fee
    """
    minutes = (seconds + 59) // 60  # ceil để được phút nguyên
    blocks = (minutes + 9) // 10    # mỗi block 10 phút, ceil
    fee = blocks * unit_price
    return blocks, fee

def handle_event(event: dict):
    """
    event: {"timestamp": "YYYY-mm-dd ...", "timestamp_unix": 123456, "license_plate": "...", "location":"A1", "status_code":"ENTERING"}
    Note: Hàm này cần được gọi trong context có state_lock (đã được lock ở process_batch)
    """
    ts = int(event.get("timestamp_unix", time.time()))
    lp = event.get("license_plate")
    loc = event.get("location")
    status = event.get("status_code")

    # Giả định đã được lock ở process_batch, không lock lại ở đây
    current = parking_state.get(loc, {
        "license_plate": None,
        "status": None,
        "enter_unix": None,
        "last_update_unix": None,
        "parked_seconds": 0,
        "fee_vnd": 0
    })

    prev_status = current["status"]

    if status == "ENTERING":
        # đặt trạng thái tạm thời (vẫn chưa đỗ)
        current["license_plate"] = lp
        current["status"] = "ENTERING"
        current["last_update_unix"] = ts
        # enter_unix sẽ set khi chuyển sang PARKED
        # ghi vào state
        parking_state[loc] = current

    elif status == "PARKED":
        # nếu mới vào PARKED thì set enter_unix = ts (lần đầu)
        if current.get("enter_unix") is None or prev_status != "PARKED" or current["license_plate"] != lp:
            current["enter_unix"] = ts
            current["parked_seconds"] = 0
            current["license_plate"] = lp
        current["status"] = "PARKED"
        current["last_update_unix"] = ts
        # fee computed on demand

        parking_state[loc] = current

    elif status == "MOVING":
        # keep previous enter_unix — moving before exiting
        current["status"] = "MOVING"
        current["last_update_unix"] = ts
        # compute parked seconds so far
        if current.get("enter_unix"):
            current["parked_seconds"] = ts - current["enter_unix"]
            _, fee = compute_fee_seconds(current["parked_seconds"], price_per_block_for(loc))
            current["fee_vnd"] = fee
        parking_state[loc] = current

    elif status == "EXITING":
        # EXITING events sẽ được xử lý bởi Spark tầng 1 và 2
        # Ở đây chỉ cập nhật status tạm thời, thông tin tính tiền sẽ đến từ parking-report
        current["status"] = "EXITING"
        current["last_update_unix"] = ts
        # Tính tạm thời để hiển thị
        if current.get("enter_unix"):
            current["parked_seconds"] = ts - current["enter_unix"]
            _, fee = compute_fee_seconds(current["parked_seconds"], price_per_block_for(loc))
            current["fee_vnd"] = fee
        parking_state[loc] = current
        # Không xóa state ở đây, sẽ xóa khi nhận được report từ Spark

def get_spark_session():
    """Lazy initialization của SparkSession"""
    global spark_session
    if spark_session is None:
        spark_session = SparkSession.builder \
            .appName("ParkingConsumerService") \
            .master(SPARK_MASTER) \
            .config("spark.sql.streaming.checkpointLocation", "/tmp/spark-checkpoint-parking") \
            .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.0") \
            .config("spark.sql.streaming.streamingQueryListeners", "") \
            .config("spark.sql.adaptive.enabled", "true") \
            .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
            .config("spark.sql.shuffle.partitions", "2") \
            .config("spark.default.parallelism", "2") \
            .getOrCreate()
        spark_session.sparkContext.setLogLevel("WARN")
    return spark_session

def handle_parking_report(report: dict):
    """
    Xử lý báo cáo từ Spark tầng 2 (parking-report topic)
    report: {"license_plate", "location", "total_duration_seconds", "total_blocks", 
             "total_cost_vnd", "is_vip", "enter_time_unix", "exit_time_unix", "status_code"}
    """
    with state_lock:
        loc = report.get("location")
        lp = report.get("license_plate")
        duration = report.get("total_duration_seconds", 0)
        cost = report.get("total_cost_vnd", 0)
        exit_time = report.get("exit_time_unix")
        enter_time = report.get("enter_time_unix")
        
        if not loc or not lp:
            return
        
        # Tạo pending payment từ báo cáo Spark
        try:
            payment_id = str(uuid.uuid4())
            pending_record = {
                "payment_id": payment_id,
                "location": loc,
                "license_plate": lp,
                "status": "PENDING_PAYMENT",
                "enter_unix": enter_time,
                "exit_unix": exit_time,
                "parked_seconds": duration,
                "fee_vnd": cost,
                "is_vip": report.get("is_vip", False),
            }
            pending_payments.append(pending_record)
        except Exception as e:
            print("Append pending payment error:", e)
        
        # Xóa khỏi state vì đã EXITING
        parking_state.pop(loc, None)

def spark_realtime_consumer_loop():
    """Consumer đọc từ parking-lot để cập nhật state realtime (ENTERING/PARKED/MOVING)"""
    max_retries = 3
    retry_count = 0
    
    while retry_count < max_retries:
        try:
            spark = get_spark_session()
            print(f"Spark realtime consumer: Đọc từ topic {TOPIC}")
            
            # Schema cho event từ Kafka
            event_schema = StructType([
                StructField("timestamp", StringType(), True),
                StructField("timestamp_unix", LongType(), True),
                StructField("license_plate", StringType(), True),
                StructField("location", StringType(), True),
                StructField("status_code", StringType(), True)
            ])
            
            # Đọc từ Kafka topic parking-lot (realtime events)
            df = spark.readStream \
                .format("kafka") \
                .option("kafka.bootstrap.servers", BOOTSTRAP) \
                .option("subscribe", TOPIC) \
                .option("startingOffsets", "latest") \
                .option("failOnDataLoss", "false") \
                .load()
            
            # Parse JSON
            df_parsed = (
                df.select(
                    from_json(col("value").cast("string"), event_schema).alias("data")
                )
                .select("data.*")
                .filter(
                    col("timestamp_unix").isNotNull()
                    & col("location").isNotNull()
                    & col("license_plate").isNotNull()
                    & col("status_code").isNotNull()
                )
                .filter(~col("status_code").isin(["EXITING"]))  # Chỉ xử lý ENTERING/PARKED/MOVING
            )
            
            # Xử lý batch và cập nhật state
            def process_batch(batch_df, batch_id):
                """Process mỗi batch và cập nhật parking_state"""
                try:
                    if not batch_df.isEmpty():
                        rows = batch_df.collect()
                        events = []
                        for row in rows:
                            try:
                                event = {
                                    "timestamp": row.timestamp if row.timestamp else None,
                                    "timestamp_unix": int(row.timestamp_unix) if row.timestamp_unix else int(time.time()),
                                    "license_plate": row.license_plate,
                                    "location": row.location,
                                    "status_code": row.status_code
                                }
                                if event.get("status_code"):
                                    events.append(event)
                            except Exception as e:
                                print(f"Error processing row in batch {batch_id}: {e}")
                                continue
                        
                        if events:
                            with state_lock:
                                for event in events:
                                    handle_event(event)
                except Exception as e:
                    print(f"Error processing batch {batch_id}:", e)
                    import traceback
                    traceback.print_exc()
            
            query = df_parsed.writeStream \
                .foreachBatch(process_batch) \
                .outputMode("append") \
                .trigger(processingTime='2 seconds') \
                .option("checkpointLocation", "/tmp/spark-checkpoint-realtime") \
                .start()
            
            print(f"Spark realtime consumer started")
            query.awaitTermination()
            
        except Exception as e:
            retry_count += 1
            print(f"Spark realtime consumer error (attempt {retry_count}/{max_retries}): {e}")
            import traceback
            traceback.print_exc()
            if retry_count >= max_retries:
                print("Max retries reached for realtime consumer")
                return
            time.sleep(5)

def spark_report_consumer_loop():
    """Consumer đọc từ parking-report để nhận thông tin tính tiền từ Spark tầng 2"""
    max_retries = 3
    retry_count = 0
    
    while retry_count < max_retries:
        try:
            spark = get_spark_session()
            print(f"Spark report consumer: Đọc từ topic {PARKING_REPORT_TOPIC}")
            
            # Schema cho report từ Spark tầng 2
            report_schema = StructType([
                StructField("license_plate", StringType(), True),
                StructField("location", StringType(), True),
                StructField("total_duration_seconds", LongType(), True),
                StructField("total_blocks", IntegerType(), True),
                StructField("total_cost_vnd", IntegerType(), True),
                StructField("is_vip", BooleanType(), True),
                StructField("enter_time_unix", LongType(), True),
                StructField("exit_time_unix", LongType(), True),
                StructField("status_code", StringType(), True)
            ])
            
            # Đọc từ Kafka topic parking-report
            df = spark.readStream \
                .format("kafka") \
                .option("kafka.bootstrap.servers", BOOTSTRAP) \
                .option("subscribe", PARKING_REPORT_TOPIC) \
                .option("startingOffsets", "latest") \
                .option("failOnDataLoss", "false") \
                .load()
            
            # Parse JSON
            df_parsed = (
                df.select(
                    from_json(col("value").cast("string"), report_schema).alias("data")
                )
                .select("data.*")
                .filter(col("total_duration_seconds").isNotNull())
            )
            
            # Xử lý batch
            def process_batch(batch_df, batch_id):
                """Process mỗi batch từ parking-report"""
                try:
                    if not batch_df.isEmpty():
                        rows = batch_df.collect()
                        reports = []
                        for row in rows:
                            try:
                                report = {
                                    "license_plate": row.license_plate,
                                    "location": row.location,
                                    "total_duration_seconds": int(row.total_duration_seconds) if row.total_duration_seconds else 0,
                                    "total_blocks": int(row.total_blocks) if row.total_blocks else 0,
                                    "total_cost_vnd": int(row.total_cost_vnd) if row.total_cost_vnd else 0,
                                    "is_vip": bool(row.is_vip) if row.is_vip is not None else False,
                                    "enter_time_unix": int(row.enter_time_unix) if row.enter_time_unix else None,
                                    "exit_time_unix": int(row.exit_time_unix) if row.exit_time_unix else None,
                                    "status_code": row.status_code
                                }
                                reports.append(report)
                            except Exception as e:
                                print(f"Error processing report row in batch {batch_id}: {e}")
                                continue
                        
                        if reports:
                            for report in reports:
                                handle_parking_report(report)
                except Exception as e:
                    print(f"Error processing report batch {batch_id}: {e}")
                    import traceback
                    traceback.print_exc()
            
            query = df_parsed.writeStream \
                .foreachBatch(process_batch) \
                .outputMode("append") \
                .trigger(processingTime='2 seconds') \
                .option("checkpointLocation", "/tmp/spark-checkpoint-report") \
                .start()
            
            print(f"Spark report consumer started")
            query.awaitTermination()
            
        except Exception as e:
            retry_count += 1
            print(f"Spark report consumer error (attempt {retry_count}/{max_retries}): {e}")
            import traceback
            traceback.print_exc()
            if retry_count >= max_retries:
                print("Max retries reached for report consumer")
                return
            time.sleep(5)

def spark_consumer_loop():
    """Chạy cả 2 consumer: realtime và report"""
    import threading
    
    # Thread 1: Realtime consumer (ENTERING/PARKED/MOVING)
    t1 = threading.Thread(target=spark_realtime_consumer_loop, daemon=True)
    t1.start()
    
    # Thread 2: Report consumer (EXITING với tính tiền)
    t2 = threading.Thread(target=spark_report_consumer_loop, daemon=True)
    t2.start()
    
    # Chờ cả 2 threads
    t1.join()
    t2.join()

def kafka_consumer_loop():
    """Fallback KafkaConsumer nếu không dùng Spark"""
    consumer = KafkaConsumer(
        TOPIC,
        bootstrap_servers=BOOTSTRAP,
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
        auto_offset_reset="earliest",
        consumer_timeout_ms=1000
    )
    print("Kafka consumer started, listening on", TOPIC)
    while True:
        try:
            for msg in consumer:
                event = msg.value
                handle_event(event)
            time.sleep(0.5)
        except Exception as e:
            print("Consumer error:", e)
            time.sleep(5)

def consumer_loop():
    """Chọn consumer dựa trên USE_SPARK flag"""
    if USE_SPARK:
        spark_consumer_loop()
    else:
        kafka_consumer_loop()

app = FastAPI()

@app.get("/state")
def get_state():
    """
    Trả về trạng thái hiện tại toàn bộ vị trí.
    """
    with state_lock:
        # build a copy and compute live parked_seconds & fee for PARKED
        result = []
        now = int(time.time())
        for loc in sorted([*parking_state.keys()]):
            cur = parking_state[loc].copy()
            if cur["status"] == "PARKED" and cur.get("enter_unix"):
                cur["parked_seconds"] = now - cur["enter_unix"]
                _, cur["fee_vnd"] = compute_fee_seconds(cur["parked_seconds"], price_per_block_for(loc))
            cur["is_vip"] = is_vip_location(loc)
            result.append({"location": loc, **cur})
    return JSONResponse(result)

@app.get("/locations_free")
def locations_free():
    """
    Trả về list vị trí trống -- số lượng vị trí ban đầu đúng theo mô phỏng trong parking_json_stream.py (từ A1-F10, 60 slot)
    """
    with state_lock:
        # Danh sách vị trí chuẩn khởi đầu từ mô phỏng (khớp parking_json_stream.py)
        all_locs = {
            "A1", "A2", "A3", "A4", "A5", "A6", "A7", "A8", "A9", "A10",
            "B1", "B2", "B3", "B4", "B5", "B6", "B7", "B8", "B9", "B10",
            "C1", "C2", "C3", "C4", "C5", "C6", "C7", "C8", "C9", "C10",
            "D1", "D2", "D3", "D4", "D5", "D6", "D7", "D8", "D9", "D10",
            "E1", "E2", "E3", "E4", "E5", "E6", "E7", "E8", "E9", "E10",
            "F1", "F2", "F3", "F4", "F5", "F6", "F7", "F8", "F9", "F10",
        }
        used = set(parking_state.keys())
        free = sorted(list(all_locs - used))
        # Xác định VIP dựa trên cấu hình tĩnh hoặc theo prefix (F*)
        derived_vips = {loc for loc in all_locs if is_vip_location(loc)}
        vip_all = sorted(list(set(VIP_LOCATIONS) | set(derived_vips)))
        return JSONResponse({
            "used_locations": sorted(list(used)),
            "free_locations": free,
            "vip_locations": vip_all,
        })

@app.get("/payments_pending")
def payments_pending():
    """
    Danh sách các lượt đỗ xe đã EXITING và đang chờ xác nhận thanh toán.
    """
    with state_lock:
        items = list(pending_payments)
    # sort by exit_unix desc to show newest first
    items.sort(key=lambda x: int(x.get("exit_unix", 0)), reverse=True)
    return JSONResponse(items)

from pydantic import BaseModel

class ConfirmPaymentBody(BaseModel):
    payment_id: str

@app.post("/payments_confirm")
def payments_confirm(body: ConfirmPaymentBody):
    """
    Xác nhận thanh toán cho một pending payment. Di chuyển sang lịch sử.
    """
    with state_lock:
        idx = next((i for i, it in enumerate(pending_payments) if it.get("payment_id") == body.payment_id), None)
        if idx is None:
            return JSONResponse({"ok": False, "message": "payment_id không tồn tại"}, status_code=404)
        rec = pending_payments.pop(idx)
        # finalize record for history
        history_record = {
            "location": rec.get("location"),
            "license_plate": rec.get("license_plate"),
            "status": "LEFT",
            "enter_unix": rec.get("enter_unix"),
            "exit_unix": rec.get("exit_unix"),
            "parked_seconds": rec.get("parked_seconds"),
            "fee_vnd": rec.get("fee_vnd"),
            "is_vip": rec.get("is_vip"),
        }
        parking_history.append(history_record)
        if len(parking_history) > MAX_HISTORY:
            del parking_history[: len(parking_history) - MAX_HISTORY]
    return JSONResponse({"ok": True})

@app.get("/history")
def history():
    """
    Trả về lịch sử các lượt đỗ xe đã rời bãi (đã EXITING/LEFT).
    """
    with state_lock:
        # Sao chép để tránh mutate khi trả về
        items = list(parking_history)
    # Sort theo exit_unix desc
    items.sort(key=lambda x: int(x.get("exit_unix", 0)), reverse=True)
    # Optional: giới hạn trả về 1000 phần tử để nhẹ
    return JSONResponse(items[:1000])
@app.get("/", response_class=HTMLResponse)
def dashboard():
    html = """
    <!doctype html>
    <html lang=\"vi\">
    <head>
      <meta charset=\"utf-8\" />
      <meta name=\"viewport\" content=\"width=device-width,initial-scale=1\" />
      <title>Parking Dashboard</title>
      <style>
        body { font-family: Arial, sans-serif; margin: 24px; }
        h1 { margin: 0 0 16px; }
        .grid { display: grid; grid-template-columns: 2fr 1fr; gap: 24px; }
        table { border-collapse: collapse; width: 100%; }
        th, td { border: 1px solid #ddd; padding: 8px; text-align: left; }
        th { background: #f5f5f5; }
        .vip { color: #b45309; font-weight: bold; }
        .tag { display: inline-block; padding: 2px 8px; border-radius: 12px; font-size: 12px; }
        .tag.vip { background: #fff7ed; border: 1px solid #fed7aa; }
        .tag.normal { background: #f1f5f9; border: 1px solid #e2e8f0; }
        ul { margin: 8px 0 0 18px; }
        .muted { color: #64748b; }
        .history-section { margin-top: 32px; }
      </style>
    </head>
    <body>
      <h1>Parking Dashboard</h1>
      <div class="grid">
        <div>
          <h2>Vị trí đang có xe</h2>
          <div style="max-height: 260px; overflow-y: auto; border: 1px solid #e2e8f0; border-radius: 8px; margin-bottom: 20px;">
            <table style="min-width: 650px;">
              <thead>
                <tr>
                  <th>Vị trí</th>
                  <th>Biển số</th>
                  <th>Trạng thái</th>
                  <th>VIP</th>
                  <th>Thời gian đỗ</th>
                  <th>Phí (VND)</th>
                  <th>Vào lúc</th>
                </tr>
              </thead>
              <tbody id="occupied-body">
                <tr><td colspan="7" class="muted">Đang tải...</td></tr>
              </tbody>
            </table>
          </div>

          <!-- Lịch sử xe đã rời bãi -->
          <div class="history-section">
            <h2>Lịch sử đỗ xe (chỉ xe đã rời bãi)</h2>
            <div style="max-height: 340px; overflow-y: auto; border: 1px solid #e2e8f0; border-radius: 8px;">
              <table style="min-width: 820px;">
                <thead>
                  <tr>
                    <th>Vị trí</th>
                    <th>Biển số</th>
                    <th>VIP</th>
                    <th>Trạng thái</th>
                    <th>Thời gian đỗ</th>
                    <th>Phí (VND)</th>
                    <th>Vào lúc</th>
                    <th>Ra lúc</th>
                  </tr>
                </thead>
                <tbody id="all-history-body">
                  <tr><td colspan="8" class="muted">Đang tải...</td></tr>
                </tbody>
              </table>
            </div>
          </div>
        </div>
        <div>
          <h2>Chờ xác nhận thanh toán</h2>
          <div style="max-height: 260px; overflow-y: auto; border: 1px solid #e2e8f0; border-radius: 8px; margin-bottom: 20px;">
            <table style="min-width: 820px;">
              <thead>
                <tr>
                  <th>Vị trí</th>
                  <th>Biển số</th>
                  <th>VIP</th>
                  <th>Thời gian đỗ</th>
                  <th>Phí (VND)</th>
                  <th>Vào lúc</th>
                  <th>Ra lúc</th>
                  <th>Hành động</th>
                </tr>
              </thead>
              <tbody id="pending-payments-body">
                <tr><td colspan="8" class="muted">Đang tải...</td></tr>
              </tbody>
            </table>
          </div>
          <h2>Sơ đồ bãi đỗ xe (A1-F10)</h2>
          <style>
            .location-cell { font-weight: bold; }
            .occupied { background: #fee2e2 !important; color: #dc2626 !important; }
            .free { background: #bbf7d0 !important; color: #059669 !important; }
          </style>
          <table style="width:100%;border-collapse:collapse">
            <thead>
              <tr>
                <th colspan="10">Tầng A</th>
              </tr>
            </thead>
            <tbody>
              <tr id="zone-A-row">
                <td id="A1" class="location-cell muted">A1</td>
                <td id="A2" class="location-cell muted">A2</td>
                <td id="A3" class="location-cell muted">A3</td>
                <td id="A4" class="location-cell muted">A4</td>
                <td id="A5" class="location-cell muted">A5</td>
                <td id="A6" class="location-cell muted">A6</td>
                <td id="A7" class="location-cell muted">A7</td>
                <td id="A8" class="location-cell muted">A8</td>
                <td id="A9" class="location-cell muted">A9</td>
                <td id="A10" class="location-cell muted">A10</td>
              </tr>
            </tbody>
            <thead>
              <tr>
                <th colspan="10">Tầng B</th>
              </tr>
            </thead>
            <tbody>
              <tr id="zone-B-row">
                <td id="B1" class="location-cell muted">B1</td>
                <td id="B2" class="location-cell muted">B2</td>
                <td id="B3" class="location-cell muted">B3</td>
                <td id="B4" class="location-cell muted">B4</td>
                <td id="B5" class="location-cell muted">B5</td>
                <td id="B6" class="location-cell muted">B6</td>
                <td id="B7" class="location-cell muted">B7</td>
                <td id="B8" class="location-cell muted">B8</td>
                <td id="B9" class="location-cell muted">B9</td>
                <td id="B10" class="location-cell muted">B10</td>
              </tr>
            </tbody>
            <thead>
              <tr>
                <th colspan="10">Tầng C</th>
              </tr>
            </thead>
            <tbody>
              <tr id="zone-C-row">
                <td id="C1" class="location-cell muted">C1</td>
                <td id="C2" class="location-cell muted">C2</td>
                <td id="C3" class="location-cell muted">C3</td>
                <td id="C4" class="location-cell muted">C4</td>
                <td id="C5" class="location-cell muted">C5</td>
                <td id="C6" class="location-cell muted">C6</td>
                <td id="C7" class="location-cell muted">C7</td>
                <td id="C8" class="location-cell muted">C8</td>
                <td id="C9" class="location-cell muted">C9</td>
                <td id="C10" class="location-cell muted">C10</td>
              </tr>
            </tbody>
            <thead>
              <tr>
                <th colspan="10">Tầng D</th>
              </tr>
            </thead>
            <tbody>
              <tr id="zone-D-row">
                <td id="D1" class="location-cell muted">D1</td>
                <td id="D2" class="location-cell muted">D2</td>
                <td id="D3" class="location-cell muted">D3</td>
                <td id="D4" class="location-cell muted">D4</td>
                <td id="D5" class="location-cell muted">D5</td>
                <td id="D6" class="location-cell muted">D6</td>
                <td id="D7" class="location-cell muted">D7</td>
                <td id="D8" class="location-cell muted">D8</td>
                <td id="D9" class="location-cell muted">D9</td>
                <td id="D10" class="location-cell muted">D10</td>
              </tr>
            </tbody>
            <thead>
              <tr>
                <th colspan="10">Tầng E</th>
              </tr>
            </thead>
            <tbody>
              <tr id="zone-E-row">
                <td id="E1" class="location-cell muted">E1</td>
                <td id="E2" class="location-cell muted">E2</td>
                <td id="E3" class="location-cell muted">E3</td>
                <td id="E4" class="location-cell muted">E4</td>
                <td id="E5" class="location-cell muted">E5</td>
                <td id="E6" class="location-cell muted">E6</td>
                <td id="E7" class="location-cell muted">E7</td>
                <td id="E8" class="location-cell muted">E8</td>
                <td id="E9" class="location-cell muted">E9</td>
                <td id="E10" class="location-cell muted">E10</td>
              </tr>
            </tbody>
            <thead>
              <tr>
                <th colspan="10" style="color:#b45309">Tầng VIP (F1 - F10)</th>
              </tr>
            </thead>
            <tbody>
              <tr id="zone-F-row">
                <td id="F1" class="location-cell muted">F1</td>
                <td id="F2" class="location-cell muted">F2</td>
                <td id="F3" class="location-cell muted">F3</td>
                <td id="F4" class="location-cell muted">F4</td>
                <td id="F5" class="location-cell muted">F5</td>
                <td id="F6" class="location-cell muted">F6</td>
                <td id="F7" class="location-cell muted">F7</td>
                <td id="F8" class="location-cell muted">F8</td>
                <td id="F9" class="location-cell muted">F9</td>
                <td id="F10" class="location-cell muted">F10</td>
              </tr>
            </tbody>
          </table>
          <div style="margin-top:16px">
            <div class="muted">Đơn giá 10 phút thường: <b id="price-normal"></b> VND</div>
            <div class="muted">Đơn giá 10 phút VIP: <b id="price-vip"></b> VND</div>
          </div>
          <script>
            // Tô màu các vị trí: còn trống màu xanh, có xe màu đỏ
            // Lấy danh sách bãi trống & bãi có xe từ /locations_free + /state
            async function updateParkingTable() {
              try {
                const [locRes, stateRes] = await Promise.all([
                  fetch('/locations_free'),
                  fetch('/state')
                ]);
                const locs = await locRes.json();
                const state = await stateRes.json();

                // Lấy danh sách tất cả vị trí
                const allLocations = [].concat(
                  locs.vip_locations || [],
                  locs.normal_locations || [],
                  locs.free_locations || [],
                );

                for (const zone of ['A','B','C','D','E','F']) {
                  for (let i = 1; i <= 10; ++i) {
                    const id = zone + i;
                    const cell = document.getElementById(id);
                    if (cell) {
                      cell.classList.remove('occupied', 'free');
                      cell.classList.add('muted');
                    }
                  }
                }

                // Những vị trí có xe: set màu đỏ (occupied)
                const occupiedLocs = new Set(
                  state
                    .filter(x => x.status === 'PARKED' || x.status === 'MOVING' || x.status === 'ENTERING')
                    .map(x => x.location)
                );
                // Những vị trí free: set màu xanh (free)
                const freeLocs = new Set(locs.free_locations || []);
                // VIP free
                (locs.vip_locations || []).forEach(function(loc) { freeLocs.add(loc); });

                for (const zone of ['A','B','C','D','E','F']) {
                  for (let i = 1; i <= 10; ++i) {
                    const id = zone + i;
                    const cell = document.getElementById(id);
                    if (cell) {
                      if (occupiedLocs.has(id)) {
                        cell.classList.remove('muted', 'free');
                        cell.classList.add('occupied');
                      } else if (freeLocs.has(id)) {
                        cell.classList.remove('muted', 'occupied');
                        cell.classList.add('free');
                      } else {
                        cell.classList.remove('occupied', 'free');
                        cell.classList.add('muted');
                      }
                    }
                  }
                }
              } catch (e) {
                // Nếu lỗi -> không đổi màu
              }
            }
            setInterval(updateParkingTable, 2000);
            window.addEventListener('DOMContentLoaded', updateParkingTable);
          </script>
        </div>
      </div>

      <script>
        const priceNormal = %PRICE_NORMAL%;
        const priceVip = %PRICE_VIP%;
        document.getElementById('price-normal').textContent = priceNormal.toLocaleString('vi-VN');
        document.getElementById('price-vip').textContent = priceVip.toLocaleString('vi-VN');

        function fmtDuration(seconds) {
          const s = Math.max(0, Math.floor(seconds || 0));
          const h = Math.floor(s / 3600);
          const m = Math.floor((s % 3600) / 60);
          const ss = s % 60;
          const parts = [];
          if (h) parts.push(h + 'h');
          if (m || h) parts.push(m + 'm');
          parts.push(ss + 's');
          return parts.join(' ');
        }

        // Lưu lịch sử trên localStorage mọi lần (giả lập, ở đây với demo lưu trên RAM tạm cho session)
        let allHistoryList = [];
        let pendingPayments = [];

        async function refresh() {
          try {
            const [stateRes, locRes, histRes, pendingRes] = await Promise.all([
              fetch('/state'),
              fetch('/locations_free'),
              fetch('/history'),
              fetch('/payments_pending')
            ]);
            const state = await stateRes.json();
            const locs = await locRes.json();
            const historyData = await histRes.json();
            const pendingData = await pendingRes.json();
            // server đã trả lịch sử đã rời bãi, chỉ cần dùng trực tiếp
            allHistoryList = Array.isArray(historyData) ? historyData : [];
            pendingPayments = Array.isArray(pendingData) ? pendingData : [];

            // Occupied table (tính cả ENTERING)
            const occupied = state.filter(x => x.status === 'PARKED' || x.status === 'MOVING' || x.status === 'ENTERING');
            const tbody = document.getElementById('occupied-body');
            tbody.innerHTML = '';
            if (occupied.length === 0) {
              const tr = document.createElement('tr');
              const td = document.createElement('td');
              td.colSpan = 7; td.className = 'muted'; td.textContent = 'Không có xe nào đang đỗ';
              tr.appendChild(td); tbody.appendChild(tr);
            } else {
              occupied.sort((a, b) => a.location.localeCompare(b.location));
              for (const rec of occupied) {
                const tr = document.createElement('tr');
                const vipTag = `<span class="tag ${rec.is_vip ? 'vip' : 'normal'}">${rec.is_vip ? 'VIP' : 'Thường'}</span>`;
                const enterTime = rec.enter_unix ? new Date(rec.enter_unix * 1000) : null;
                tr.innerHTML = `
                  <td>${rec.location}</td>
                  <td>${rec.license_plate || ''}</td>
                  <td>${rec.status}</td>
                  <td>${vipTag}</td>
                  <td>${fmtDuration(rec.parked_seconds || 0)}</td>
                  <td>${(rec.fee_vnd || 0).toLocaleString('vi-VN')}</td>
                  <td>${enterTime ? enterTime.toLocaleString('vi-VN') : ''}</td>
                `;
                tbody.appendChild(tr);
              }
            }

            // Hiển thị lịch sử đỗ xe chỉ những xe đã rời bãi
            const allHistoryBody = document.getElementById('all-history-body');
            allHistoryBody.innerHTML = '';
            if (allHistoryList.length === 0) {
              const tr = document.createElement('tr');
              const td = document.createElement('td');
              td.colSpan = 8; td.className = 'muted'; td.textContent = 'Chưa có xe nào rời bãi';
              tr.appendChild(td); allHistoryBody.appendChild(tr);
            } else {
              let count = 0;
              for (const rec of allHistoryList) {
                // Giới hạn 100 entries hiển thị để tránh quá dài
                if (++count > 100) break;
                const tr = document.createElement('tr');
                const vipTag = `<span class="tag ${rec.is_vip ? 'vip' : 'normal'}">${rec.is_vip ? 'VIP' : 'Thường'}</span>`;
                const enterTime = rec.enter_unix ? new Date(rec.enter_unix * 1000) : null;
                const exitTime = rec.exit_unix ? new Date(rec.exit_unix * 1000) : null;
                tr.innerHTML = `
                  <td>${rec.location}</td>
                  <td>${rec.license_plate || ''}</td>
                  <td>${vipTag}</td>
                  <td>${rec.status}</td>
                  <td>${fmtDuration(rec.parked_seconds || 0)}</td>
                  <td>${(rec.fee_vnd || 0).toLocaleString('vi-VN')}</td>
                  <td>${enterTime ? enterTime.toLocaleString('vi-VN') : ''}</td>
                  <td>${exitTime ? exitTime.toLocaleString('vi-VN') : ''}</td>
                `;
                allHistoryBody.appendChild(tr);
              }
            }

            // Pending payments table
            const pendingBody = document.getElementById('pending-payments-body');
            pendingBody.innerHTML = '';
            if (pendingPayments.length === 0) {
              const tr = document.createElement('tr');
              const td = document.createElement('td');
              td.colSpan = 8; td.className = 'muted'; td.textContent = 'Không có yêu cầu thanh toán nào';
              tr.appendChild(td); pendingBody.appendChild(tr);
            } else {
              pendingPayments.sort((a, b) => (b.exit_unix || 0) - (a.exit_unix || 0));
              for (const rec of pendingPayments) {
                const tr = document.createElement('tr');
                const vipTag = `<span class="tag ${rec.is_vip ? 'vip' : 'normal'}">${rec.is_vip ? 'VIP' : 'Thường'}</span>`;
                const enterTime = rec.enter_unix ? new Date(rec.enter_unix * 1000) : null;
                const exitTime = rec.exit_unix ? new Date(rec.exit_unix * 1000) : null;
                const btnId = `btn-${rec.payment_id}`;
                tr.innerHTML = `
                  <td>${rec.location}</td>
                  <td>${rec.license_plate || ''}</td>
                  <td>${vipTag}</td>
                  <td>${fmtDuration(rec.parked_seconds || 0)}</td>
                  <td>${(rec.fee_vnd || 0).toLocaleString('vi-VN')}</td>
                  <td>${enterTime ? enterTime.toLocaleString('vi-VN') : ''}</td>
                  <td>${exitTime ? exitTime.toLocaleString('vi-VN') : ''}</td>
                  <td><button id="${btnId}">Xác nhận thanh toán</button></td>
                `;
                pendingBody.appendChild(tr);
                const btn = document.getElementById(btnId);
                if (btn) {
                  btn.addEventListener('click', async () => {
                    btn.disabled = true;
                    try {
                      await fetch('/payments_confirm', {
                        method: 'POST',
                        headers: { 'Content-Type': 'application/json' },
                        body: JSON.stringify({ payment_id: rec.payment_id })
                      });
                    } catch (e) {
                    } finally {
                      // refresh both pending and history
                      refresh();
                    }
                  });
                }
              }
            }

          } catch (e) {
            console.error(e);
          }
        }

        refresh();
        setInterval(refresh, 2000);
      </script>
    </body>
    </html>
    """
    html = html.replace('%PRICE_NORMAL%', str(PRICE_PER_10MIN_BLOCK))
    html = html.replace('%PRICE_VIP%', str(VIP_PRICE_PER_10MIN_BLOCK))
    return HTMLResponse(content=html)

def start_consumer_thread():
    """Start consumer thread - Spark streaming hoặc Kafka consumer"""
    t = threading.Thread(target=consumer_loop, daemon=True)
    t.start()
    return t

if __name__ == "__main__":
    start_consumer_thread()
    uvicorn.run(app, host="0.0.0.0", port=8000)
