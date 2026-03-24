#!/bin/bash

# Script tạo các bucket mặc định trên MinIO
# Thực thi sau khi MinIO khởi động

# Thiết lập biến môi trường
export MINIO_ROOT_USER=minioadmin
export MINIO_ROOT_PASSWORD=minioadmin
export MINIO_ENDPOINT=http://localhost:9000

# Cài đặt MinIO CLI (nếu chưa có)
# wget https://dl.min.io/client/mc/release/linux-amd64/mc
# chmod +x mc
# ./mc --version

# Thiết lập cầu nối đến MinIO
mc alias set minio $MINIO_ENDPOINT $MINIO_ROOT_USER $MINIO_ROOT_PASSWORD

# Tạo các bucket cho Delta Lake Medallion Architecture
echo "Tạo bucket bronze..."
mc mb minio/bronze --ignore-existing

echo "Tạo bucket silver..."
mc mb minio/silver --ignore-existing

echo "Tạo bucket gold..."
mc mb minio/gold --ignore-existing

# Tạo policy công khai cho buckets (tuỳ chọn)
# mc policy set public minio/bronze
# mc policy set public minio/silver
# mc policy set public minio/gold

echo "✓ Tất cả buckets đã được tạo thành công!"
