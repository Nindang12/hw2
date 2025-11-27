"""
Tier2: Spark Structured Streaming - Tính phí đỗ xe (stateful)
Tested OK với Spark 3.5.1 + Python 3.9+
"""

import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, struct, to_json
from pyspark.sql.types import (
    StructType, StructField, StringType, LongType,
    BooleanType, DoubleType, TimestampType
)
from pyspark.sql.streaming.state import GroupState, GroupStateTimeout
from typing import Iterator, List, Dict, Any
from pyspark.sql import Row

# ========================
# Cấu hình
# ========================
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "192.168.1.7:9092")
KAFKA_STATE_TOPIC = os.getenv("KAFKA_STATE_TOPIC", "parking-state")
KAFKA_OUTPUT_TOPIC = os.getenv("KAFKA_OUTPUT_TOPIC", "parking-processed")
SPARK_MASTER = os.getenv("SPARK_MASTER", "spark://192.168.1.7:7077")
CHECKPOINT_LOCATION = os.getenv("CHECKPOINT_LOCATION", "./checkpoints/tier2_billing")

PRICE_PER_10MIN_BLOCK = float(os.getenv("PRICE_PER_10MIN_BLOCK", "5000"))
VIP_PRICE_PER_10MIN_BLOCK = float(os.getenv("VIP_PRICE_PER_10MIN_BLOCK", "8000"))

# Schema từ Tier1
parking_state_schema = StructType([
    StructField("timestamp", StringType(), True),
    StructField("location", StringType(), True),
    StructField("license_plate", StringType(), True),
    StructField("status", StringType(), True),
    StructField("is_occupied", BooleanType(), True),
    StructField("is_vip", BooleanType(), True),
    StructField("latest_timestamp_unix", LongType(), True),
    StructField("processed_at", StringType(), True),
])

# ========================
# Tính phí
# ========================
def calc_fee(parked_seconds: int, is_vip: bool) -> float:
    if not parked_seconds or parked_seconds <= 0:
        return 0.0
    minutes = (parked_seconds + 59) // 60          # làm tròn lên phút
    blocks = (minutes + 9) // 10                   # mỗi block 10 phút
    price = VIP_PRICE_PER_10MIN_BLOCK if is_vip else PRICE_PER_10MIN_BLOCK
    return float(blocks * price)

# ========================
# Stateful processing function (CHỈNH SỬA CHÍNH Ở ĐÂY)
# ========================
def process_parking_events(
    key: tuple,                                   # (location, license_plate)
    inputs: Iterator[Row],
    old_state: GroupState
) -> Iterator[Dict[str, Any]]:

    location, license_plate = key

    # --- Khôi phục state cũ ---
    if old_state.exists():
        state = old_state.get()
    else:
        state = {
            "enter_ts": None,      # timestamp khi vào bãi (unix seconds)
            "is_vip": False,
            "session_open": False
        }

    results: List[Dict[str, Any]] = []

    # Duyệt từng event theo thứ tự thời gian (Spark đã sort theo processing time, nhưng để chắc chắn)
    events = sorted(inputs, key=lambda r: r.latest_timestamp_unix or 0)

    for row in events:
        status = row.status
        ts_unix = row.latest_timestamp_unix or 0
        is_vip = bool(row.is_vip)

        # Cập nhật thông tin VIP mới nhất (có thể thay đổi trong phiên)
        state["is_vip"] = is_vip

        if status in ("ENTERING", "PARKED"):
            # Bắt đầu phiên đỗ mới nếu chưa có
            if not state["session_open"]:
                state["enter_ts"] = ts_unix
                state["session_open"] = True

        elif status == "MOVING":
            # Xe đang di chuyển trong bãi → vẫn tính là đang đỗ
            if not state["session_open"]:
                state["enter_ts"] = ts_unix
                state["session_open"] = True

            # Có thể xuất hóa đơn tạm thời tại đây nếu muốn
            # (ở đây mình không xuất khi MOVING, chỉ khi EXITING)

        elif status == "EXITING":
            # Tính phí khi xe ra khỏi bãi
            parked_seconds = (ts_unix - state["enter_ts"]) if state["session_open"] and state["enter_ts"] else 0
            fee = calc_fee(parked_seconds, state["is_vip"])

            results.append({
                "timestamp": row.timestamp,
                "location": location,
                "license_plate": license_plate,
                "status": "BILLED",                     # đánh dấu đã tính tiền
                "is_occupied": False,
                "is_vip": state["is_vip"],
                "parked_duration_seconds": parked_seconds,
                "parked_duration_minutes": round(parked_seconds / 60.0, 2),
                "price_per_block": VIP_PRICE_PER_10MIN_BLOCK if state["is_vip"] else PRICE_PER_10MIN_BLOCK,
                "total_fee_vnd": fee,
                "processed_at": row.processed_at
            })

            # Đóng phiên và xóa state
            state["session_open"] = False
            state["enter_ts"] = None
            old_state.remove()          # xóa state hoàn toàn
            old_state.update(state)
            continue  # không cần set timeout nữa vì đã remove

        # Các trạng thái khác (IDLE, UNKNOWN,...) bỏ qua hoặc log

    # --- Cập nhật state nếu phiên vẫn đang mở ---
    if state["session_open"]:
        old_state.update(state)
        # Timeout sau 30 phút không có event mới → tự động đóng phiên (tránh leak state)
        old_state.setTimeoutDuration("30 minutes")
    else:
        old_state.remove()

    return iter(results)

# ========================
# Spark Session
# ========================
def create_spark_session():
    return (SparkSession.builder
            .appName("Tier2_ParkingBilling")
            .master(SPARK_MASTER)
            .config("spark.sql.streaming.checkpointLocation", CHECKPOINT_LOCATION)
            .config("spark.sql.adaptive.enabled", "true")
            .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
            .getOrCreate())

# ========================
# Main
# ========================
def process_parking_events_rdd(
    key: tuple,
    iterator: Iterator[Row],
    state: GroupState
) -> Iterator[dict]:

    location, license_plate = key
    events = sorted(list(iterator), key=lambda x: x.latest_timestamp_unix or 0)

    # Khôi phục state
    if state.exists():
        st = state.get()
    else:
        st = {"enter_ts": None, "is_vip": False, "session_open": False}

    results = []

    for row in events:
        ts = row.latest_timestamp_unix or 0
        status = row.status
        is_vip = bool(row.is_vip)
        st["is_vip"] = is_vip

        if status in ("ENTERING", "PARKED"):
            if not st["session_open"]:
                st["enter_ts"] = ts
                st["session_open"] = True

        elif status == "EXITING":
            parked = (ts - st["enter_ts"]) if st["session_open"] and st["enter_ts"] else 0
            fee = calc_fee(parked, st["is_vip"])

            results.append({
                "timestamp": row.timestamp,
                "location": location,
                "license_plate": license_plate,
                "status": "BILLED",
                "is_occupied": False,
                "is_vip": st["is_vip"],
                "parked_duration_seconds": parked,
                "parked_duration_minutes": round(parked / 60.0, 2),
                "price_per_block": VIP_PRICE_PER_10MIN_BLOCK if st["is_vip"] else PRICE_PER_10MIN_BLOCK,
                "total_fee_vnd": fee,
                "processed_at": row.processed_at
            })

            # Đóng phiên
            st["session_open"] = False
            st["enter_ts"] = None
            state.remove()

    # Nếu vẫn đang đỗ → giữ state
    if st["session_open"]:
        state.update(st)
        state.setTimeoutDuration("30 minutes")

    return iter(results)
def main():
    from pyspark.rdd import RDD
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    # Đọc từ Kafka
    raw = (spark.readStream
           .format("kafka")
           .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
           .option("subscribe", KAFKA_STATE_TOPIC)
           .option("startingOffsets", "earliest")
           .option("failOnDataLoss", "false")
           .load())

    events = (raw
              .select(from_json(col("value").cast("string"), parking_state_schema).alias("data"))
              .select("data.*")
              .filter(col("location").isNotNull() & col("license_plate").isNotNull()))

    # Stateful processing
    billed = (events
          .rdd                                  # ← CHUYỂN THÀNH RDD ĐÂY LÀ CHÌA KHÓA!
          .map(lambda row: ( (row.location, row.license_plate), row ))  # tạo key-value
          .mapGroupsWithState(
              GroupStateTimeout.ProcessingTimeTimeout()
          )(process_parking_events_rdd)         # hàm phải viết lại một chút
          .toDF()                               # chuyển lại thành DataFrame nếu cần
          .selectExpr("*", "value.*").drop("value"))  # unpack kết quả

    # Debug console
    console_query = (billed_stream.writeStream
                     .format("console")
                     .option("truncate", False)
                     .outputMode("update")
                     .start())

    # Ghi ra Kafka topic mới
    kafka_output = (billed_stream
                    .select(
                        col("location").cast("string").alias("key"),
                        to_json(struct("*")).alias("value")
                    )
                    .writeStream
                    .format("kafka")
                    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
                    .option("topic", KAFKA_OUTPUT_TOPIC)
                    .option("checkpointLocation", f"{CHECKPOINT_LOCATION}/kafka_out")
                    .outputMode("update")
                    .start())

    spark.streams.awaitAnyTermination()

if __name__ == "__main__":
    main()