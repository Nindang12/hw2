"""
Tier1: Spark Structured Streaming - cập nhật trạng thái realtime cho từng (location, license_plate)

- Đầu vào: Kafka topic `parking-events` (raw sự kiện vào/ra bãi)
- Đầu ra: Kafka topic `parking-state` (trạng thái mới nhất mỗi xe)

File này KHÔNG tính phí, chỉ chuẩn hoá và giữ trạng thái hiện tại để Tier2 dùng.

Chú ý: Code này đã tương thích Spark 3.5.1 (dùng hàm agg với arg_max mới)
"""

import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    from_json,
    from_unixtime,
    expr,
    udf,
    when,
    current_timestamp,
    max as spark_max,
    struct,
)
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    LongType,
    BooleanType,
)

# ========================
# Cấu hình
# ========================

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "192.168.1.19:9092")
KAFKA_EVENTS_TOPIC = os.getenv("KAFKA_EVENTS_TOPIC", "parking-events")
KAFKA_STATE_TOPIC = os.getenv("KAFKA_STATE_TOPIC", "parking-state")
SPARK_MASTER = os.getenv("SPARK_MASTER", "spark://192.168.1.19:7077")
CHECKPOINT_LOCATION = os.getenv(
    "CHECKPOINT_LOCATION", "file:///home/haminhchien/hw2/checkpoints/parking_tier1_state"
)

# Schema cho dữ liệu sự kiện thô
parking_event_schema = StructType(
    [
        StructField("timestamp", StringType(), True),
        StructField("timestamp_unix", LongType(), True),
        StructField("license_plate", StringType(), True),
        StructField("location", StringType(), True),
        StructField("status_code", StringType(), True),
    ]
)


def is_vip_location(location: str) -> bool:
    """Kiểm tra location có thuộc tầng VIP (F*) hay không."""
    if not location:
        return False
    return location.upper().startswith("F")


def create_spark_session() -> SparkSession:
    spark = (
        SparkSession.builder.appName("ParkingLotTier1State")
        .master(SPARK_MASTER)
        .config(
            "spark.sql.streaming.checkpointLocation",
            CHECKPOINT_LOCATION,
        )
        .config("spark.sql.adaptive.enabled", "true")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def main():
    spark = create_spark_session()

    print(f"[Tier1] Starting from Kafka topic: {KAFKA_EVENTS_TOPIC}")
    print(f"[Tier1] Bootstrap servers: {KAFKA_BOOTSTRAP}")
    print(f"[Tier1] Output topic (state): {KAFKA_STATE_TOPIC}")
    print(f"[Tier1] Checkpoint location: {CHECKPOINT_LOCATION}")
    print(f"[Tier1] NOTE: If you see checkpoint incompatibility error, delete the checkpoint directory:")
    print(f"[Tier1]   rm -rf {CHECKPOINT_LOCATION}")

    # UDF VIP
    is_vip_udf = udf(is_vip_location, BooleanType())

    # Đọc stream từ Kafka (sự kiện thô)
    kafka_stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", KAFKA_EVENTS_TOPIC)
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .load()
    )

    # Parse JSON
    parsed = (
        kafka_stream.select(
            from_json(col("value").cast("string"), parking_event_schema).alias("data")
        )
        .select("data.*")
        .filter(
            col("license_plate").isNotNull()
            & col("location").isNotNull()
            & col("status_code").isNotNull()
        )
    )

    # Thêm event_timestamp (dùng cho watermark)
    parsed = parsed.withColumn(
        "event_timestamp", from_unixtime(col("timestamp_unix")).cast("timestamp")
    )

    # Sử dụng struct để lấy status_code tương ứng với timestamp_unix max
    # Tạo struct với timestamp_unix làm key để max() sẽ chọn struct có timestamp lớn nhất
    state_stream = (
        parsed.withWatermark("event_timestamp", "10 minutes")
        .groupBy(col("location"), col("license_plate"))
        .agg(
            spark_max(
                struct(
                    col("timestamp_unix").alias("ts"),
                    col("status_code").alias("status"),
                    col("timestamp").alias("ts_str")
                )
            ).alias("latest")
        )
        .select(
            col("location"),
            col("license_plate"),
            col("latest.ts").alias("latest_timestamp_unix"),
            col("latest.status").alias("latest_status"),
            col("latest.ts_str").alias("latest_timestamp_str"),
        )
        .withColumn("is_vip", is_vip_udf(col("location")))
        .withColumn(
            "is_occupied",
            when(col("latest_status").isin(["PARKED", "MOVING", "EXITING"]), True).otherwise(
                False
            ),
        )
        .withColumn("processed_at", current_timestamp().cast("string"))
        .select(
            col("latest_timestamp_str").alias("timestamp"),
            col("location"),
            col("license_plate"),
            col("latest_status").alias("status"),
            col("is_occupied"),
            col("is_vip"),
            col("latest_timestamp_unix"),
            col("processed_at"),
        )
    )

    # Console output để debug
    query_console = (
        state_stream.writeStream.outputMode("update")
        .format("console")
        .option("truncate", "false")
        .option("numRows", 50)
        .trigger(processingTime="10 seconds")
        .start()
    )

    # Ghi state ra Kafka cho Tier2 / UI
    query_kafka = (
        state_stream.selectExpr(
            "CAST(location AS STRING) AS key", "to_json(struct(*)) AS value"
        )
        .writeStream.outputMode("update")
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("topic", KAFKA_STATE_TOPIC)
        .option(
            "checkpointLocation",
            f"{CHECKPOINT_LOCATION}/kafka_output",
        )
        .trigger(processingTime="10 seconds")
        .start()
    )

    print("[Tier1] Streaming started. Waiting for data...")
    print(f"[Tier1] Console output: enabled")
    print(f"[Tier1] Kafka state topic: {KAFKA_STATE_TOPIC}")

    try:
        spark.streams.awaitAnyTermination()
    except KeyboardInterrupt:
        print("[Tier1] Stopping Spark Streaming...")
        query_console.stop()
        query_kafka.stop()


if __name__ == "__main__":
    main()

