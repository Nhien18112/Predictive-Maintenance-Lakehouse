# Dashboards & Visualization Layer

Thư mục này chứa các cấu hình và file snap backup cho Apache Superset.

## Nội dung

### superset_export.zip
- File backup chứa tất cả cấu hình biểu đồ, dashboard, bộ dữ liệu (datasets) từ Superset
- Có thể sử dụng để khôi phục hoặc cấu hình mới trên Superset instance khác

## Các Dashboard dự kiến

1. **Real-time Monitoring Dashboard**
   - Trạng thái sức khỏe các thiết bị (Health Score)
   - Biểu đồ nhiệt độ, áp suất thực tế
   - Cảnh báo bất thường (Anomalies)

2. **Predictive Analytics Dashboard**
   - Dự báo RUL (Remaining Useful Life)
   - Xu hướng suy giảm hiệu năng
   - Gợi ý bảo trì

3. **Historical Analysis**
   - So sánh hiệu năng thiết bị theo thời gian
   - Phân tích nguyên nhân hỏng hóc
   - Báo cáo bảo trì

## Hướng dẫn sử dụng

### Import Dashboard từ backup
1. Mở Superset tại `http://localhost:8088`
2. Đăng nhập với tài khoản default
3. Admin → Settings → Import Dashboards
4. Chọn file `superset_export.zip`

### Tạo Dashboard mới
1. Vào Data → Upload CSV (nếu cần)
2. SQL Lab → Viết query Trino
3. Visualization → Chọn loại biểu đồ
4. Thêm vào Dashboard mới

### Kết nối Data Source
- **Type**: Trino
- **Host**: trino
- **Port**: 8080
- **Database**: delta
- **Schema**: bronze, silver, gold

## Kỹ thuật sử dụng

- **SQL Engine**: Trino (query Delta Lake trên MinIO)
- **Visualization**: Apache Superset charts
- **Real-time Updates**: Refresh Dashboard mỗi 30 giây
