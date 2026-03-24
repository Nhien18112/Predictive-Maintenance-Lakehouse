import os
import time
import json
import numpy as np
import threading
from datetime import datetime
from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable

TOPIC_NAME = 'sensor_hydraulic'
MACHINE_ID = 'Hydraulic_01'
DATA_DIR = 'dataset1'

# Phân loại cảm biến theo tần số lấy mẫu
SENSORS_100HZ = ['VS1', 'PS1', 'PS2', 'PS3', 'PS4', 'PS5', 'PS6', 'EPS1']
SENSORS_10HZ = ['FS1', 'FS2']
SENSORS_1HZ = ['TS1', 'TS2', 'TS3', 'TS4', 'CE', 'CP', 'SE']

# ==========================================
# CƠ CHẾ KẾT NỐI KAFKA & TẠO TOPIC CHUẨN PRODUCTION
# ==========================================
producer = None
while producer is None:
    try:
        print("Đang kết nối tới Kafka Cluster (kafka-1, kafka-2, kafka-3)...")
        producer = KafkaProducer(
            bootstrap_servers=['kafka-1:9094', 'kafka-2:9094', 'kafka-3:9094'],
            api_version=(3, 5, 0), # Fix lỗi Timeout/Metadata
            value_serializer=lambda v: json.dumps(v).encode('utf-8')
        )
        print("✅ Kết nối Kafka thành công!")
        
        # --- BƯỚC KHỞI ĐỘNG MỀM (WARM-UP) ---
        print(f"Đang yêu cầu Kafka tạo Topic '{TOPIC_NAME}'...")
        # Gửi 1 tin nhắn nháp và chờ tối đa 15s để Kafka setup xong phân vùng
        producer.send(TOPIC_NAME, value={"status": "system_init"}).get(timeout=15)
        print("✅ Topic đã sẵn sàng! Bắt đầu xả lũ dữ liệu đa luồng...")
        # ------------------------------------

    except NoBrokersAvailable:
        print("⏳ Kafka chưa mở cửa. Đang thử lại sau 5 giây...")
        time.sleep(5)
    except Exception as e:
        print(f"⏳ Đang chờ Kafka khởi tạo Topic (Lỗi: {e}). Thử lại sau 5s...")
        producer = None # Reset lại producer để thử lại từ đầu
        time.sleep(5)
# ==========================================

def load_sensor_group(sensor_list):
    """Đọc và bẻ phẳng toàn bộ file txt trong một nhóm cảm biến"""
    data_dict = {}
    for sensor in sensor_list:
        filepath = os.path.join(DATA_DIR, f"{sensor}.txt")
        if os.path.exists(filepath):
            data_dict[sensor] = np.loadtxt(filepath).flatten()
        else:
            print(f"[Cảnh báo] Bỏ qua {sensor} vì không tìm thấy file.")
    return data_dict

def stream_data(data_dict, freq_label, delay):
    """Hàm chạy ngầm cho từng luồng tần số"""
    if not data_dict:
        return
    
    max_length = len(list(data_dict.values())[0])
    
    for i in range(max_length):
        payload = {
            "machine_id": MACHINE_ID,
            "frequency": freq_label,
            "timestamp": datetime.utcnow().isoformat(),
            "sensors": {sensor: float(arr[i]) for sensor, arr in data_dict.items() if i < len(arr)}
        }
        producer.send(TOPIC_NAME, value=payload)
        
        # Chỉ in log của luồng 1Hz cho đỡ trôi màn hình
        if freq_label == "1Hz":
            print(f"[Hydraulic - {freq_label}] Đã gửi batch dữ liệu: {list(payload['sensors'].keys())}")
            
        time.sleep(delay)

if __name__ == "__main__":
    print(f"Đang tải toàn bộ dữ liệu từ {DATA_DIR} lên RAM. Vui lòng đợi...")
    
    data_100hz = load_sensor_group(SENSORS_100HZ)
    data_10hz = load_sensor_group(SENSORS_10HZ)
    data_1hz = load_sensor_group(SENSORS_1HZ)

    print("Tải hoàn tất! Kích hoạt máy Thủy lực với 3 luồng song song...")
    
    # Tạo 3 luồng (Thread) chạy độc lập
    t1 = threading.Thread(target=stream_data, args=(data_100hz, "100Hz", 0.01))
    t2 = threading.Thread(target=stream_data, args=(data_10hz, "10Hz", 0.1))
    t3 = threading.Thread(target=stream_data, args=(data_1hz, "1Hz", 1.0))
    
    t1.start()
    t2.start()
    t3.start()
    
    t1.join()
    t2.join()
    t3.join()