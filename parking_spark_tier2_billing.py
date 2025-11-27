"""
Tier2: Spark Structured Streaming - tính thời gian đỗ và phí đỗ xe với stateful session
"""

import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, struct, to_json
from pyspark.sql.types import (
    StructType, StructField, StringType, LongType, BooleanType, DoubleType
)
from pyspark.sql.streaming.state import GroupState

# ========================
# Cấu hình
# ========================

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "192.168.1.19:9092")
KAFKA_STATE_TOPIC = os.getenv("KAFKA_STATE_TOPIC", "parking-state")
KAFKA_OUTPUT_TOPIC = os.getenv("KAFKA_OUTPUT_TOPIC", "parking-processed")
SPARK_MASTER = os.getenv("SPARK_MASTER", "spark://192.168.1.19:7077")
CHECKPOINT_LOCATION = os.getenv("CHECKPOINT_LOCATION", "file:///home/haminhchien/hw2/checkpoints/tier2_billing")

PRICE_PER_10MIN_BLOCK = float(os.getenv("PRICE_PER_10MIN_BLOCK", "5000"))
VIP_PRICE_PER_10MIN_BLOCK = float(os.getenv("VIP_PRICE_PER_10MIN_BLOCK", "8000"))

# Schema từ Tier1
parking_state_schema = StructType([
    StructField("timestamp", StringType()),
    StructField("location", StringType()),
    StructField("license_plate", StringType()),
    StructField("status", StringType()),
    StructField("is_occupied", BooleanType()),
    StructField("is_vip", BooleanType()),
    StructField("latest_timestamp_unix", LongType()),
    StructField("processed_at", StringType()),
])

# ========================
# Tính phí
# ========================
def calc_fee(parked_seconds, is_vip):
    if parked_seconds is None or parked_seconds <= 0:
        return 0.0

    minutes = (parked_seconds + 59) // 60
    blocks = (minutes + 9) // 10
    price = VIP_PRICE_PER_10MIN_BLOCK if is_vip else PRICE_PER_10MIN_BLOCK
    return float(blocks * price)

# ========================
# Spark Session
# ========================
def create_spark_session():
    spark = (
        SparkSession.builder
        .appName("Tier2Billing")
        .master(SPARK_MASTER)
        .config("spark.sql.streaming.checkpointLocation", CHECKPOINT_LOCATION)
        .config("spark.sql.adaptive.enabled", "false")   # Tắt Adaptive cho streaming
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark

# ========================
# Xử lý stateful
# ========================
def process_parking(key, values, state):
    location, license_plate = key

    # Load state
    if state.exists:  # exists là property, không phải method
        st = state.get()
    else:
        st = {
            "enter_timestamp": None,
            "is_vip": False,
            "session_open": False
        }

    results = []

    # Ensure values is list (fix for it being generator sometimes in PySpark)
    sorted_values = sorted(list(values), key=lambda r: getattr(r, 'latest_timestamp_unix', 0) or 0)
    
    # Debug: Log số lượng events được xử lý
    # print(f"[DEBUG] Processing {len(sorted_values)} events for {location}/{license_plate}")

    for row in sorted_values:
        status = row.status
        ts_unix = row.latest_timestamp_unix or 0
        is_vip = row.is_vip

        # ============ ENTERING or PARKED ============
        if status in ("ENTERING", "PARKED"):
            if not st["session_open"]:
                st["enter_timestamp"] = ts_unix
                st["session_open"] = True
                # Debug: Log khi bắt đầu session mới
                # print(f"[DEBUG] New session started: {location}/{license_plate} at {ts_unix}")

            st["is_vip"] = is_vip
            state.update(st)
            state.setTimeoutDuration("30 minutes")  # Timeout is set via API
            
            # Tùy chọn: Có thể xuất thông tin tạm thời ngay cả khi chỉ có PARKED
            # (Uncomment nếu muốn thấy output ngay khi PARKED)
            # if status == "PARKED" and st["enter_timestamp"] is not None:
            #     parked = ts_unix - st["enter_timestamp"]
            #     fee = calc_fee(parked, st["is_vip"])
            #     results.append({
            #         "timestamp": row.timestamp,
            #         "location": location,
            #         "license_plate": license_plate,
            #         "status": "PARKED",
            #         "is_occupied": row.is_occupied,
            #         "is_vip": st["is_vip"],
            #         "parked_duration_seconds": parked,
            #         "parked_duration_minutes": parked / 60.0 if parked is not None else 0.0,
            #         "price_per_block": VIP_PRICE_PER_10MIN_BLOCK if st["is_vip"] else PRICE_PER_10MIN_BLOCK,
            #         "total_fee_vnd": fee,
            #         "processed_at": row.processed_at
            #     })

        # ============ MOVING ============
        elif status == "MOVING":
            if not st["session_open"]:
                st["enter_timestamp"] = ts_unix
                st["session_open"] = True

            st["is_vip"] = is_vip
            state.update(st)

            if st["enter_timestamp"] is not None:
                parked = ts_unix - st["enter_timestamp"]
            else:
                parked = 0

            fee = calc_fee(parked, st["is_vip"])

            results.append({
                "timestamp": row.timestamp,
                "location": location,
                "license_plate": license_plate,
                "status": status,
                "is_occupied": row.is_occupied,
                "is_vip": st["is_vip"],
                "parked_duration_seconds": parked,
                "parked_duration_minutes": parked / 60.0 if parked is not None else 0.0,
                "price_per_block": VIP_PRICE_PER_10MIN_BLOCK if st["is_vip"] else PRICE_PER_10MIN_BLOCK,
                "total_fee_vnd": fee,
                "processed_at": row.processed_at
            })

        # ============ EXITING ============
        elif status == "EXITING":
            if st["session_open"] and st["enter_timestamp"] is not None:
                parked = ts_unix - st["enter_timestamp"]
            else:
                parked = 0

            fee = calc_fee(parked, is_vip)

            results.append({
                "timestamp": row.timestamp,
                "location": location,
                "license_plate": license_plate,
                "status": status,
                "is_occupied": row.is_occupied,
                "is_vip": is_vip,
                "parked_duration_seconds": parked,
                "parked_duration_minutes": parked / 60.0 if parked is not None else 0.0,
                "price_per_block": VIP_PRICE_PER_10MIN_BLOCK if is_vip else PRICE_PER_10MIN_BLOCK,
                "total_fee_vnd": fee,
                "processed_at": row.processed_at
            })

            state.remove()
            return results

    # Giữ state
    if st["session_open"]:
        state.update(st)
        state.setTimeoutDuration("30 minutes")

    return results

# ========================
# Main
# ========================
def main():
    spark = create_spark_session()

    print(f"[Tier2] Starting from Kafka topic: {KAFKA_STATE_TOPIC}")
    print(f"[Tier2] Bootstrap servers: {KAFKA_BOOTSTRAP}")
    print(f"[Tier2] Output topic: {KAFKA_OUTPUT_TOPIC}")
    print(f"[Tier2] Checkpoint location: {CHECKPOINT_LOCATION}")

    # Read Kafka
    kafka_df = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", KAFKA_STATE_TOPIC)
        .option("startingOffsets", "earliest")  # Đổi thành earliest để đọc tất cả dữ liệu
        .option("failOnDataLoss", "false")
        .load()
    )

    event_df = kafka_df.select(
        from_json(col("value").cast("string"), parking_state_schema).alias("data")
    ).select("data.*")

    # Filter out rows with null location or license_plate to avoid None keys
    event_df = event_df.filter(
        (col("location").isNotNull()) & (col("license_plate").isNotNull())
    )
    
    # Debug: Thêm console output để xem dữ liệu vào
    debug_query = (
        event_df.writeStream
        .format("console")
        .option("truncate", "false")
        .option("numRows", 20)
        .trigger(processingTime="10 seconds")
        .start()
    )
    print("[Tier2] Debug: Input events console output enabled")

    # Group by key và sử dụng applyInPandasWithState
    # Trong Spark Structured Streaming, cần dùng groupBy với columns và applyInPandasWithState
    from pyspark.sql.streaming.state import GroupStateTimeout
    from pyspark.sql import Row
    import pandas as pd
    
    # Định nghĩa output schema
    output_schema = StructType([
        StructField("timestamp", StringType()),
        StructField("location", StringType()),
        StructField("license_plate", StringType()),
        StructField("status", StringType()),
        StructField("is_occupied", BooleanType()),
        StructField("is_vip", BooleanType()),
        StructField("parked_duration_seconds", LongType()),
        StructField("parked_duration_minutes", DoubleType()),
        StructField("price_per_block", DoubleType()),
        StructField("total_fee_vnd", DoubleType()),
        StructField("processed_at", StringType()),
    ])
    
    # State schema
    state_schema = StructType([
        StructField("enter_timestamp", LongType()),
        StructField("is_vip", BooleanType()),
        StructField("session_open", BooleanType()),
    ])
    
    # Function cho applyInPandasWithState
    # applyInPandasWithState nhận: key (tuple hoặc pandas DataFrame), values (pandas DataFrame), state (GroupState)
    def process_parking_pandas(key, values_df, state):
        """Function cho applyInPandasWithState - nhận key (tuple) và values (pandas DataFrame)"""
        # Xử lý key - có thể là tuple hoặc DataFrame
        if isinstance(key, tuple):
            # key là tuple (location, license_plate)
            location, license_plate = key
            key_tuple = (location, license_plate)
        elif isinstance(key, pd.DataFrame):
            # key là DataFrame (trường hợp này ít xảy ra)
            if len(key) == 0:
                yield pd.DataFrame(columns=[field.name for field in output_schema.fields])
                return
            location = key.iloc[0]['location']
            license_plate = key.iloc[0]['license_plate']
            key_tuple = (location, license_plate)
        else:
            # Fallback: thử lấy từ attributes
            location = getattr(key, 'location', None)
            license_plate = getattr(key, 'license_plate', None)
            if location is None or license_plate is None:
                yield pd.DataFrame(columns=[field.name for field in output_schema.fields])
                return
            key_tuple = (location, license_plate)
        
        # Chuyển values_df thành list of Row objects
        if not isinstance(values_df, pd.DataFrame) or len(values_df) == 0:
            # Nếu không có values, chỉ update state nếu cần
            if state.exists:  # exists là property, không phải method
                st = state.get()
                if st["session_open"]:
                    state.update(st)
                    state.setTimeoutDuration("30 minutes")
            yield pd.DataFrame(columns=[field.name for field in output_schema.fields])
            return
        
        # Chuyển pandas DataFrame thành list of Row objects
        rows = [Row(**row.to_dict()) for _, row in values_df.iterrows()]
        
        # Gọi hàm xử lý chính
        results = process_parking(key_tuple, iter(rows), state)
        
        # Chuyển kết quả thành pandas DataFrame và yield
        if results:
            yield pd.DataFrame(results)
        else:
            yield pd.DataFrame(columns=[field.name for field in output_schema.fields])
    
    # Sử dụng groupBy với columns và applyInPandasWithState
    grouped = (
        event_df.groupBy(col("location"), col("license_plate"))
        .applyInPandasWithState(
            func=process_parking_pandas,
            outputStructType=output_schema,
            stateStructType=state_schema,
            outputMode="update",
            timeoutConf=GroupStateTimeout.ProcessingTimeTimeout
        )
    )

    # Console debug
    console = (
        grouped.writeStream.outputMode("update")
        .format("console")
        .option("truncate", "false")
        .option("numRows", 50)
        .start()
    )

    # ===== Kafka output =====
    out_df = grouped.select(
        col("location").cast("string").alias("key"),
        to_json(struct("*")).alias("value")
    )

    kafka_out = (
        out_df.writeStream.outputMode("update")
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("topic", KAFKA_OUTPUT_TOPIC)
        .option("checkpointLocation", f"{CHECKPOINT_LOCATION}/kafka_out")
        .start()
    )

    try:
        spark.streams.awaitAnyTermination()
    except KeyboardInterrupt:
        print("Stopping Spark Streaming...")
        debug_query.stop()
        console.stop()
        kafka_out.stop()

if __name__ == "__main__":
    main()
