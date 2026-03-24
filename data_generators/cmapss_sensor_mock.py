import pandas as pd
import json
import time
import os
import glob
from datetime import datetime
from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable

TOPIC_NAME = 'sensor_cmapss'
DATA_DIR = 'dataset2'

columns = ['machine_id', 'cycle', 'op_setting_1', 'op_setting_2', 'op_setting_3'] + [f'sensor_{i}' for i in range(1, 22)]

# ==========================================
# CƠ CHẾ KẾT NỐI KAFKA CHUẨN PRODUCTION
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
        print(" Kết nối Kafka thành công!")
    except NoBrokersAvailable:
        print(" Kafka chưa sẵn sàng. Đang thử lại sau 5 giây...")
        time.sleep(5)
# ==========================================

# Tìm tất cả các file train trong dataset2
train_files = glob.glob(os.path.join(DATA_DIR, 'train_FD00*.txt'))

if not train_files:
    print(f"Lỗi: Không tìm thấy file train_FD*.txt nào trong thư mục {DATA_DIR}")
    exit()

print(f"Đã tìm thấy {len(train_files)} tập dữ liệu C-MAPSS. Bắt đầu stream...")

for filepath in sorted(train_files):
    filename = os.path.basename(filepath)
    print(f"\n---> ĐANG XỬ LÝ TẬP DỮ LIỆU: {filename} <---")
    
    df = pd.read_csv(filepath, sep=r'\s+', header=None, names=columns)
    
    for index, row in df.iterrows():
        sensor_readings = {f"s_{i}": row[f'sensor_{i}'] for i in range(1, 22)}
        
        payload = {
            "dataset_origin": filename,
            "machine_id": f"Engine_{filename[-5:-4]}_{int(row['machine_id']):03d}",
            "machine_type": "Turbofan_Engine",
            "cycle": int(row['cycle']),
            "timestamp": datetime.utcnow().isoformat(),
            "settings": {
                "op_1": row['op_setting_1'],
                "op_2": row['op_setting_2'],
                "op_3": row['op_setting_3']
            },
            "sensors": sensor_readings
        }
        
        producer.send(TOPIC_NAME, value=payload)
        
        if index % 50 == 0:
            print(f"[{filename}] Đã gửi dữ liệu - {payload['machine_id']} (Chu kỳ {payload['cycle']})")
            
        time.sleep(0.05)