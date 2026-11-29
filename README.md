# Phân tích Dữ liệu NYC Yellow Taxi 2023 (`Processing → Analytics`)

Đồ án học phần **Nhập môn Dữ liệu lớn** — Tập trung vào giai đoạn **`Processing → Analytics`** sử dụng **Apache Spark (Spark SQL & PySpark MLlib)** trên cụm Docker Standalone.

## 1. Kiến trúc & Luồng dữ liệu

```text
[Chuẩn bị đầu vào]
  data/raw/*.parquet (NYC TLC 2023) ──► 02_prepare_input.py ──► data/processed/ (Parquet sạch, phân vùng theo tháng)

[Phạm vi chính: Processing → Analytics]
  data/processed/ + taxi_zone_lookup.csv
        ├──► 03_analytics_kpis.py        (Spark SQL + Broadcast Join) ──► outputs/kpis/*.csv
        ├──► 04_analytics_clustering.py  (PySpark MLlib K-Means)      ──► outputs/clusters/*.csv
        └──► 05_benchmark.py             (Spark vs Pandas: Time & RAM)──► outputs/benchmarks/*.csv
```

## 2. Cấu trúc thư mục

```text
TLC/
├── docker-compose.yml        # Cụm Spark Standalone: 1 Master + 1 Worker (4 cores, 4 GB RAM)
├── requirements.txt          # Thư viện Python trên máy host (cho tải dữ liệu & benchmark Pandas)
├── data/
│   ├── raw/                  # Parquet gốc từ NYC TLC + taxi_zone_lookup.csv
│   └── processed/            # Parquet sạch phân vùng theo pickup_month (Input của Analytics)
├── scripts/
│   └── 00_check_cluster.py   # Kiểm tra kết nối cụm Spark & đọc thử dữ liệu mẫu
├── outputs/                  # Kết quả CSV (kpis/, clusters/, benchmarks/)
└── docs/evidence/            # Ảnh chụp Spark UI (:4040, :8080) và log thực nghiệm
```

## 3. Khởi động và kiểm tra cụm Spark (Chặng 1)

1. Bật **Docker Desktop**, sau đó dựng cụm Spark:

```powershell
docker compose up -d
docker compose ps
```

2. Mở giao diện quản lý trên trình duyệt:
   - **Spark Master UI**: http://localhost:8080 (kiểm tra có `1 Alive Worker`, `4 Cores`, `4.0 GiB Memory`)
   - **Spark Worker UI**: http://localhost:8081
   - **Spark Application UI**: http://localhost:4040 *(chỉ hiển thị khi đang có job Spark chạy)*

3. Chạy script kiểm tra kết nối cụm và đọc thử dữ liệu mẫu `2023-01`:

```powershell
docker compose exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /workspace/scripts/00_check_cluster.py
```

*(Mẹo: thêm `--hold-ui 60` vào cuối lệnh trên để giữ cổng `http://localhost:4040` mở trong 60 giây khi cần xem hoặc chụp ảnh màn hình Spark UI).*

4. Tắt cụm khi không sử dụng:

```powershell
docker compose down
```
