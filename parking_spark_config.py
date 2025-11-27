"""
Cấu hình và helper functions cho hệ thống Spark Streaming bãi đỗ xe
"""

import os
from typing import Dict, Any

# Cấu hình Kafka
KAFKA_CONFIG = {
    "bootstrap_servers": os.getenv('KAFKA_BOOTSTRAP', '192.168.1.7:9092'),
    "input_topic": os.getenv('KAFKA_TOPIC', 'parking-events'),
    "output_topic": os.getenv('KAFKA_OUTPUT_TOPIC', 'parking-processed'),
}

# Cấu hình Spark
SPARK_CONFIG = {
    "master": os.getenv('SPARK_MASTER', 'local[*]'),
    "app_name": "ParkingLotStreaming",
    "checkpoint_location": os.getenv('CHECKPOINT_LOCATION', './checkpoints/parking_streaming'),
}

# Cấu hình giá đỗ xe
PRICING_CONFIG = {
    "price_per_10min_block": float(os.getenv('PRICE_PER_10MIN_BLOCK', '5000')),  # VND
    "vip_price_per_10min_block": float(os.getenv('VIP_PRICE_PER_10MIN_BLOCK', '8000')),  # VND
    "vip_floor_prefix": "F",  # Tầng F là VIP
}

# Cấu hình streaming
STREAMING_CONFIG = {
    "watermark_delay": "10 minutes",
    "window_duration": "30 seconds",
    "trigger_interval": "10 seconds",
    "output_mode": "update",
}

# Danh sách các tầng và vị trí
PARKING_FLOORS = {
    "A": list(range(1, 11)),  # A1-A10
    "B": list(range(1, 11)),  # B1-B10
    "C": list(range(1, 11)),  # C1-C10
    "D": list(range(1, 11)),  # D1-D10
    "E": list(range(1, 11)),  # E1-E10
    "F": list(range(1, 11)),  # F1-F10 (VIP)
}

def is_vip_location(location: str) -> bool:
    """Kiểm tra xem location có phải VIP không"""
    if not location:
        return False
    return location.upper().startswith(PRICING_CONFIG["vip_floor_prefix"])


def calculate_parking_fee(parked_seconds: int, is_vip: bool) -> Dict[str, Any]:
    """
    Tính phí đỗ xe
    
    Args:
        parked_seconds: Thời gian đỗ (giây)
        is_vip: Có phải tầng VIP không
    
    Returns:
        Dict chứa blocks, total_fee_vnd, price_per_block
    """
    if parked_seconds <= 0:
        return {
            "blocks": 0,
            "total_fee_vnd": 0.0,
            "price_per_block": PRICING_CONFIG["vip_price_per_10min_block"] if is_vip 
                              else PRICING_CONFIG["price_per_10min_block"]
        }
    
    price_per_block = (PRICING_CONFIG["vip_price_per_10min_block"] if is_vip 
                      else PRICING_CONFIG["price_per_10min_block"])
    
    minutes = (parked_seconds + 59) // 60  # Làm tròn lên
    blocks = (minutes + 9) // 10  # Mỗi block 10 phút, làm tròn lên
    total_fee = blocks * price_per_block
    
    return {
        "blocks": blocks,
        "total_fee_vnd": round(total_fee, 2),
        "price_per_block": price_per_block
    }


def get_parking_status_info(status_code: str) -> Dict[str, Any]:
    """
    Lấy thông tin về trạng thái đỗ xe
    
    Returns:
        Dict chứa is_occupied, status_description
    """
    status_map = {
        "ENTERING": {"is_occupied": False, "description": "Đang vào"},
        "PARKED": {"is_occupied": True, "description": "Đã đỗ"},
        "MOVING": {"is_occupied": True, "description": "Đang di chuyển"},
        "EXITING": {"is_occupied": True, "description": "Đang ra"},
    }
    
    return status_map.get(status_code, {"is_occupied": False, "description": "Unknown"})


def get_all_parking_locations() -> list:
    """Lấy danh sách tất cả các vị trí đỗ xe"""
    locations = []
    for floor, spots in PARKING_FLOORS.items():
        for spot in spots:
            locations.append(f"{floor}{spot}")
    return locations


def get_vip_locations() -> list:
    """Lấy danh sách các vị trí VIP"""
    return [f"F{i}" for i in PARKING_FLOORS["F"]]


def get_regular_locations() -> list:
    """Lấy danh sách các vị trí thường"""
    locations = []
    for floor, spots in PARKING_FLOORS.items():
        if floor != "F":  # Bỏ qua tầng F (VIP)
            for spot in spots:
                locations.append(f"{floor}{spot}")
    return locations

