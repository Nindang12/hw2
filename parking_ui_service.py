"""
UI Service cho hệ thống bãi đỗ xe
Consume từ Kafka topic parking-processed (output từ Spark Streaming)
"""

import time
import json
import threading
from datetime import datetime
from fastapi import FastAPI
from fastapi.responses import JSONResponse, HTMLResponse
from pydantic import BaseModel
import uvicorn
import os
from kafka import KafkaConsumer
import uuid

# Cấu hình
KAFKA_BOOTSTRAP = os.getenv('KAFKA_BOOTSTRAP', '192.168.1.19:9092')  # Sửa để khớp với các service khác
KAFKA_INPUT_TOPIC = os.getenv('KAFKA_OUTPUT_TOPIC', 'parking-processed')  # Topic từ Spark
PRICE_PER_10MIN_BLOCK = float(os.getenv('PRICE_PER_10MIN_BLOCK', '5000'))
VIP_PRICE_PER_10MIN_BLOCK = float(os.getenv('VIP_PRICE_PER_10MIN_BLOCK', '8000'))

# In-memory state: { location: {license_plate, status, enter_unix, last_update_unix, parked_seconds, fee_vnd, is_vip} }
parking_state = {}
state_lock = threading.Lock()

# In-memory history of finished parkings (only EXITING/LEFT)
parking_history = []
MAX_HISTORY = int(os.getenv('MAX_HISTORY', '2000'))

# In-memory pending payments waiting for confirmation
pending_payments = []

# Danh sách tất cả vị trí
ALL_LOCATIONS = {
    "A1", "A2", "A3", "A4", "A5", "A6", "A7", "A8", "A9", "A10",
    "B1", "B2", "B3", "B4", "B5", "B6", "B7", "B8", "B9", "B10",
    "C1", "C2", "C3", "C4", "C5", "C6", "C7", "C8", "C9", "C10",
    "D1", "D2", "D3", "D4", "D5", "D6", "D7", "D8", "D9", "D10",
    "E1", "E2", "E3", "E4", "E5", "E6", "E7", "E8", "E9", "E10",
    "F1", "F2", "F3", "F4", "F5", "F6", "F7", "F8", "F9", "F10",
}


def is_vip_location(location: str) -> bool:
    """Kiểm tra xem location có phải VIP (tầng F) không"""
    if not location:
        return False
    return location.upper().startswith('F')


def parse_timestamp(timestamp_str: str) -> int:
    """Parse timestamp string thành unix timestamp"""
    try:
        if timestamp_str:
            dt = datetime.strptime(timestamp_str, "%Y-%m-%d %H:%M:%S")
            return int(dt.timestamp())
    except:
        pass
    return int(time.time())


def handle_spark_output(data: dict):
    """
    Xử lý dữ liệu từ Spark Streaming output
    data: {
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
    """
    with state_lock:
        location = data.get("location")
        license_plate = data.get("license_plate")
        status = data.get("status")
        is_occupied = data.get("is_occupied", False)
        parked_seconds = data.get("parked_duration_seconds", 0)
        total_fee_vnd = data.get("total_fee_vnd", 0.0)
        is_vip = data.get("is_vip", False)
        timestamp_str = data.get("timestamp", "")
        
        if not location or not license_plate:
            return
        
        # Parse timestamp
        timestamp_unix = parse_timestamp(timestamp_str)
        
        # Lấy state hiện tại hoặc khởi tạo mới
        current = parking_state.get(location, {
            "license_plate": None,
            "status": None,
            "enter_unix": None,
            "last_update_unix": None,
            "parked_seconds": 0,
            "fee_vnd": 0,
            "is_vip": False
        })
        
        prev_status = current.get("status")
        
        # Cập nhật thông tin
        current["license_plate"] = license_plate
        current["status"] = status
        current["last_update_unix"] = timestamp_unix
        current["parked_seconds"] = parked_seconds
        current["fee_vnd"] = total_fee_vnd
        current["is_vip"] = is_vip
        
        # Xử lý enter_unix: set khi chuyển sang PARKED lần đầu
        if status == "PARKED":
            if current.get("enter_unix") is None or prev_status != "PARKED":
                # Tính enter_unix từ timestamp hiện tại trừ đi parked_seconds
                current["enter_unix"] = timestamp_unix - parked_seconds
        elif status == "ENTERING":
            # Chưa đỗ, chưa set enter_unix
            current["enter_unix"] = None
        elif status in ["MOVING", "EXITING"]:
            # Giữ nguyên enter_unix nếu đã có
            if current.get("enter_unix") is None:
                current["enter_unix"] = timestamp_unix - parked_seconds
        
        # Xử lý EXITING: chuyển sang pending payment và history
        if status == "EXITING" and prev_status != "EXITING":
            # Tạo pending payment
            payment_id = str(uuid.uuid4())
            pending_record = {
                "payment_id": payment_id,
                "location": location,
                "license_plate": license_plate,
                "status": "PENDING_PAYMENT",
                "enter_unix": current.get("enter_unix"),
                "exit_unix": timestamp_unix,
                "parked_seconds": parked_seconds,
                "fee_vnd": total_fee_vnd,
                "is_vip": is_vip,
            }
            pending_payments.append(pending_record)
            
            # Xóa khỏi state sau một khoảng thời gian (hoặc giữ lại cho đến khi confirm)
            # Ở đây ta giữ lại để hiển thị, sẽ xóa khi confirm payment
        
        # Cập nhật state
        parking_state[location] = current


def kafka_consumer_loop():
    """Consumer đọc từ Kafka topic parking-processed"""
    max_retries = 3
    retry_count = 0
    
    while retry_count < max_retries:
        try:
            consumer = KafkaConsumer(
                KAFKA_INPUT_TOPIC,
                bootstrap_servers=KAFKA_BOOTSTRAP,
                value_deserializer=lambda m: json.loads(m.decode("utf-8")),
                auto_offset_reset="latest",
                consumer_timeout_ms=1000,
                group_id="parking-ui-service"
            )
            print(f"Kafka consumer started, listening on {KAFKA_INPUT_TOPIC}")
            print(f"Bootstrap servers: {KAFKA_BOOTSTRAP}")
            
            # Kiểm tra xem topic có tồn tại không
            try:
                topics = consumer.list_consumer_group_offsets()
                print(f"Available topics: {consumer.topics()}")
            except Exception as e:
                print(f"Warning: Could not list topics: {e}")
            
            message_count = 0
            while True:
                try:
                    for msg in consumer:
                        message_count += 1
                        try:
                            data = msg.value
                            # Spark output có thể là JSON string hoặc dict
                            if isinstance(data, str):
                                data = json.loads(data)
                            
                            print(f"[UI] Received message #{message_count}: {data.get('status', 'UNKNOWN')} - {data.get('location', 'N/A')}/{data.get('license_plate', 'N/A')}")
                            handle_spark_output(data)
                        except Exception as e:
                            print(f"Error processing message: {e}")
                            import traceback
                            traceback.print_exc()
                    time.sleep(0.1)
                    if message_count == 0:
                        print(f"[UI] Waiting for messages from {KAFKA_INPUT_TOPIC}... (no messages received yet)")
                        time.sleep(5)  # Đợi lâu hơn nếu chưa có message
                except Exception as e:
                    print(f"Consumer error: {e}")
                    time.sleep(5)
        except Exception as e:
            retry_count += 1
            print(f"Kafka consumer error (attempt {retry_count}/{max_retries}): {e}")
            import traceback
            traceback.print_exc()
            if retry_count >= max_retries:
                print("Max retries reached for Kafka consumer")
                return
            time.sleep(5)


# FastAPI app
app = FastAPI()


@app.get("/state")
def get_state():
    """
    Trả về trạng thái hiện tại toàn bộ vị trí.
    """
    with state_lock:
        result = []
        now = int(time.time())
        for loc in sorted([*parking_state.keys()]):
            cur = parking_state[loc].copy()
            # Cập nhật parked_seconds và fee nếu đang PARKED
            if cur["status"] == "PARKED" and cur.get("enter_unix"):
                elapsed = now - cur["enter_unix"]
                cur["parked_seconds"] = elapsed
                # Tính lại fee
                minutes = (elapsed + 59) // 60
                blocks = (minutes + 9) // 10
                price_per_block = VIP_PRICE_PER_10MIN_BLOCK if cur.get("is_vip") else PRICE_PER_10MIN_BLOCK
                cur["fee_vnd"] = blocks * price_per_block
            result.append({"location": loc, **cur})
    return JSONResponse(result)


@app.get("/locations_free")
def locations_free():
    """
    Trả về list vị trí trống.
    """
    with state_lock:
        used = set(parking_state.keys())
        free = sorted(list(ALL_LOCATIONS - used))
        # VIP locations (tầng F)
        vip_locations = sorted([loc for loc in ALL_LOCATIONS if is_vip_location(loc)])
        # Normal locations
        normal_locations = sorted([loc for loc in ALL_LOCATIONS if not is_vip_location(loc)])
        
        return JSONResponse({
            "used_locations": sorted(list(used)),
            "free_locations": free,
            "vip_locations": vip_locations,
            "normal_locations": normal_locations,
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
        
        # Xóa khỏi state nếu còn
        location = rec.get("location")
        if location in parking_state:
            # Chỉ xóa nếu status là EXITING
            if parking_state[location].get("status") == "EXITING":
                del parking_state[location]
        
        # Finalize record for history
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
        items = list(parking_history)
    # Sort theo exit_unix desc
    items.sort(key=lambda x: int(x.get("exit_unix", 0)), reverse=True)
    # Giới hạn trả về 1000 phần tử
    return JSONResponse(items[:1000])


@app.get("/", response_class=HTMLResponse)
def dashboard():
    """Dashboard HTML giống như parking_consumer_service.py"""
    html = """
    <!doctype html>
    <html lang="vi">
    <head>
      <meta charset="utf-8" />
      <meta name="viewport" content="width=device-width,initial-scale=1" />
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
            async function updateParkingTable() {
              try {
                const [locRes, stateRes] = await Promise.all([
                  fetch('/locations_free'),
                  fetch('/state')
                ]);
                const locs = await locRes.json();
                const state = await stateRes.json();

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
        const priceNormal = """ + str(int(PRICE_PER_10MIN_BLOCK)) + """;
        const priceVip = """ + str(int(VIP_PRICE_PER_10MIN_BLOCK)) + """;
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
    return HTMLResponse(html)


def main():
    """Main function để chạy service"""
    import threading
    
    # Start Kafka consumer trong background thread
    consumer_thread = threading.Thread(target=kafka_consumer_loop, daemon=True)
    consumer_thread.start()
    
    print("Starting Parking UI Service...")
    print(f"Kafka Bootstrap: {KAFKA_BOOTSTRAP}")
    print(f"Kafka Input Topic: {KAFKA_INPUT_TOPIC}")
    print(f"Price Normal: {PRICE_PER_10MIN_BLOCK} VND/10min")
    print(f"Price VIP: {VIP_PRICE_PER_10MIN_BLOCK} VND/10min")
    print("Dashboard available at http://localhost:8000")
    
    # Run FastAPI server
    uvicorn.run(app, host="0.0.0.0", port=8000)


if __name__ == "__main__":
    main()

