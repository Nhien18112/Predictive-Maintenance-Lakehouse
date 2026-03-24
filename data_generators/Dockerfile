# Sử dụng môi trường Python nhẹ nhàng
FROM python:3.10-slim

# Thiết lập thư mục làm việc bên trong container
WORKDIR /app

# CÀI ĐẶT THƯ VIỆN 1 LẦN DUY NHẤT LÚC BUILD IMAGE
RUN pip install --no-cache-dir kafka-python numpy pandas

# (Lưu ý: Chúng ta không COPY code vào đây vì trong docker-compose 
# ta đã dùng 'volumes' để map thẳng code từ máy thật vào rồi, tiện cho việc sửa code)