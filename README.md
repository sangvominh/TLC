# Phân tích Dữ liệu NYC Yellow Taxi 2023 (`Processing → Analytics`)

Đồ án học phần **Nhập môn Dữ liệu lớn** — Tập trung vào giai đoạn **`Processing → Analytics`** sử dụng **Apache Spark (Spark SQL & PySpark MLlib)** trên cụm Docker Standalone.

## 1. Kiến trúc & Luồng dữ liệu

```text
[Chuẩn bị đầu vào]
  01_download_data.py ──► data/raw/*.parquet ──► 02_prepare_input.py ──► data/processed/yellow_2023/pickup_month=*

[Phạm vi chính: Processing → Analytics]
  data/processed/yellow_2023/ + taxi_zone_lookup.csv
        ├──► 03_analytics_kpis.py        (Spark SQL + Broadcast Join) ──► outputs/kpis/*.csv
        ├──► 04_analytics_clustering.py  (PySpark MLlib K-Means)      ──► outputs/clusters/*.csv
        └──► 05_benchmark.py             (Spark vs Pandas: Time & RAM)──► outputs/benchmarks/*.csv
```

## 2. Cấu trúc thư mục

```text
TLC/
├── docker-compose.yml            # Cụm Spark Standalone: 1 Master + 1 Worker (4 cores, 4 GB RAM)
├── requirements.txt              # Thư viện Python trên máy host (cho benchmark Pandas)
├── data/
│   ├── raw/                      # Parquet gốc từ NYC TLC + taxi_zone_lookup.csv
│   └── processed/yellow_2023/    # Parquet sạch phân vùng theo pickup_month (Input Contract)
├── scripts/
│   ├── 00_check_cluster.py       # Kiểm tra kết nối cụm Spark & đọc thử dữ liệu mẫu
│   ├── 01_download_data.py       # Tải tự động dữ liệu các tháng năm 2023 từ NYC TLC
│   └── 02_prepare_input.py       # Lọc dữ liệu bẩn & xuất Parquet phân vùng theo pickup_month
├── outputs/                      # Kết quả CSV (input_quality_summary.csv, kpis/, clusters/, benchmarks/)
└── docs/evidence/                # Ảnh chụp Spark UI (:4040, :8080) và log thực nghiệm
```

## 3. Hướng dẫn chạy từng bước

### Bước 0 — Khởi động và kiểm tra cụm Spark (Chặng 1)

```powershell
docker compose up -d
docker compose exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /workspace/scripts/00_check_cluster.py
```

- **Spark Master UI**: http://localhost:8080
- **Spark Worker UI**: http://localhost:8081
- **Spark Application UI**: http://localhost:4040 *(thêm `--hold-ui 60` khi cần giữ giao diện mở để chụp ảnh)*

### Bước 1 — Tải dữ liệu từ NYC TLC (Chặng 2)

Repo có sẵn mẫu tháng `2023-01` và `taxi_zone_lookup.csv`. Khi cần tải thêm các tháng khác để mở rộng quy mô:

```powershell
python scripts/01_download_data.py --months 1          # Kiểm tra tháng 1 có sẵn
python scripts/01_download_data.py --months 1-3        # Tải 3 tháng đầu năm 2023
python scripts/01_download_data.py --months 1-12       # Tải đủ 12 tháng năm 2023 (~38 triệu dòng)
```

### Bước 2 — Chuẩn bị đầu vào chuẩn cho Analytics (Chặng 2)

Làm sạch theo 6 quy tắc thực tế, chặn rò rỉ ngày biên tháng, chuẩn hóa schema và lưu Parquet phân vùng theo `pickup_month`:

```powershell
docker compose exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /workspace/scripts/02_prepare_input.py --months 1
```

Kết quả tạo ra:
- `/data/processed/yellow_2023/pickup_month=1/*.parquet` (dữ liệu đầu vào chuẩn của giai đoạn `Analytics`)
- `/outputs/input_quality_summary.csv` (thống kê dòng thô, dòng sạch, tỷ lệ loại bỏ, thời gian xử lý)
