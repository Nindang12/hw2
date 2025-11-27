#!/bin/bash
# Script để chạy Parking UI Service

# Cấu hình mặc định
export KAFKA_BOOTSTRAP=${KAFKA_BOOTSTRAP:-"192.168.1.7:9092"}
export KAFKA_OUTPUT_TOPIC=${KAFKA_OUTPUT_TOPIC:-"parking-processed"}
export PRICE_PER_10MIN_BLOCK=${PRICE_PER_10MIN_BLOCK:-"5000"}
export VIP_PRICE_PER_10MIN_BLOCK=${VIP_PRICE_PER_10MIN_BLOCK:-"8000"}

echo "Starting Parking UI Service..."
echo "Kafka Bootstrap: $KAFKA_BOOTSTRAP"
echo "Kafka Input Topic: $KAFKA_OUTPUT_TOPIC"
echo "Price Normal: $PRICE_PER_10MIN_BLOCK VND/10min"
echo "Price VIP: $VIP_PRICE_PER_10MIN_BLOCK VND/10min"
echo ""
echo "Dashboard will be available at: http://localhost:8000"
echo ""

# Chạy UI service
python parking_ui_service.py

