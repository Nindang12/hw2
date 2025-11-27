#!/bin/bash
# Script để chạy Spark Streaming application

# Cấu hình mặc định
export KAFKA_BOOTSTRAP=${KAFKA_BOOTSTRAP:-"192.168.1.7:9092"}
export KAFKA_TOPIC=${KAFKA_TOPIC:-"parking-events"}
export KAFKA_OUTPUT_TOPIC=${KAFKA_OUTPUT_TOPIC:-"parking-processed"}
export SPARK_MASTER=${SPARK_MASTER:-"local[*]"}
export CHECKPOINT_LOCATION=${CHECKPOINT_LOCATION:-"./checkpoints/parking_streaming"}

# Cấu hình giá
export PRICE_PER_10MIN_BLOCK=${PRICE_PER_10MIN_BLOCK:-"5000"}
export VIP_PRICE_PER_10MIN_BLOCK=${VIP_PRICE_PER_10MIN_BLOCK:-"8000"}

# Tạo thư mục checkpoint nếu chưa có
mkdir -p ${CHECKPOINT_LOCATION}

echo "Starting Spark Streaming Application..."
echo "Kafka Bootstrap: $KAFKA_BOOTSTRAP"
echo "Input Topic: $KAFKA_TOPIC"
echo "Output Topic: $KAFKA_OUTPUT_TOPIC"
echo "Spark Master: $SPARK_MASTER"
echo "Checkpoint: $CHECKPOINT_LOCATION"

# Chạy Spark application
spark-submit \
    --master $SPARK_MASTER \
    --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1 \
    --conf "spark.sql.streaming.checkpointLocation=$CHECKPOINT_LOCATION" \
    --conf "spark.sql.adaptive.enabled=true" \
    --conf "spark.sql.adaptive.coalescePartitions.enabled=true" \
    parking_spark_streaming.py

