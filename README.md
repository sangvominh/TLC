# Phân tích Dữ liệu NYC Yellow Taxi 2023 (`Processing → Analytics`)

Đồ án học phần **Nhập môn Dữ liệu lớn** — Tập trung vào giai đoạn **`Processing → Analytics`** sử dụng **Apache Spark (Spark SQL & PySpark MLlib)** trên cụm Docker Standalone.

## 1. Kiến trúc & Luồng dữ liệu

```text
[Chuẩn bị đầu vào]
  01_download_data.py ──► data/raw/*.parquet ──► 02_prepare_input.py ──► data/processed/yellow_2023/pickup_month=*

[Phạm vi chính: Processing → Analytics]
  data/processed/yellow_2023/ + taxi_zone_lookup.csv
        ├──► 03_analytics_kpis.py        (Spark SQL + Broadcast Join) ──► outputs/kpis/*.csv (6 bảng KPI)
        ├──► 04_analytics_clustering.py  (PySpark MLlib K-Means)      ──► outputs/clusters/*.csv (3 bảng phân cụm)
        └──► 05_benchmark.py             (Spark vs Pandas: Time & RAM)──► outputs/benchmarks/*.csv
```

## 2. Cấu trúc thư mục

```text
TLC/
├── Dockerfile                    # Mở rộng apache/spark:4.1.4 bổ sung numpy cho PySpark MLlib
├── docker-compose.yml            # Cụm Spark Standalone: 1 Master + 1 Worker (4 cores, 4 GB RAM)
├── requirements.txt              # Thư viện Python trên máy host (cho benchmark Pandas)
├── data/
│   ├── raw/                      # Parquet gốc từ NYC TLC + taxi_zone_lookup.csv
│   └── processed/yellow_2023/    # Parquet sạch phân vùng theo pickup_month (Input Contract)
├── scripts/
│   ├── 00_check_cluster.py       # Kiểm tra kết nối cụm Spark & đọc thử dữ liệu mẫu
│   ├── 01_download_data.py       # Tải tự động dữ liệu các tháng năm 2023 từ NYC TLC
│   ├── 02_prepare_input.py       # Lọc dữ liệu bẩn & xuất Parquet phân vùng theo pickup_month
│   ├── 03_analytics_kpis.py      # [Analytics 1] 6 KPI nghiệp vụ bằng Spark SQL + Broadcast Join
│   └── 04_analytics_clustering.py# [Analytics 2] Phân cụm vùng taxi bằng K-Means (PySpark MLlib)
├── outputs/
│   ├── input_quality_summary.csv # Thống kê chất lượng dữ liệu đầu vào
│   ├── kpis/                     # 6 tệp CSV kết quả KPI nghiệp vụ
│   ├── clusters/                 # 3 tệp CSV đánh giá chọn K và hồ sơ phân cụm vùng taxi
│   └── benchmarks/               # Kết quả đo hiệu năng Spark vs Pandas
└── docs/evidence/                # Ảnh chụp Spark UI (:4040, :8080) và log thực nghiệm
```

## 3. Hướng dẫn chạy từng bước

### Bước 0 — Khởi động và kiểm tra cụm Spark (Chặng 1)

```powershell
docker compose up -d --build
docker compose exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /workspace/scripts/00_check_cluster.py
```

- **Spark Master UI**: http://localhost:8080
- **Spark Worker UI**: http://localhost:8081
- **Spark Application UI**: http://localhost:4040 *(thêm `--hold-ui 60` khi cần giữ giao diện mở để chụp ảnh)*

### Bước 1 — Tải dữ liệu từ NYC TLC (Chặng 2)

```powershell
python scripts/01_download_data.py --months 1          # Kiểm tra tháng 1 có sẵn
python scripts/01_download_data.py --months 1-3        # Tải 3 tháng đầu năm 2023
python scripts/01_download_data.py --months 1-12       # Tải đủ 12 tháng năm 2023 (~38 triệu dòng)
```

### Bước 2 — Chuẩn bị đầu vào chuẩn cho Analytics (Chặng 2)

```powershell
docker compose exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /workspace/scripts/02_prepare_input.py --months 1
```

### Bước 3 — Phân tích 6 KPI nghiệp vụ bằng Spark SQL (Chặng 3)

Áp dụng **Partition Pruning**, **Column Pruning**, **In-Memory Caching (`.cache()`)** và **Broadcast Hash Join**:

```powershell
docker compose exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /workspace/scripts/03_analytics_kpis.py --months 1
```

Xuất 6 bảng CSV tại `outputs/kpis/`:
1. `kpi1_hourly_demand_revenue.csv`: Số chuyến, doanh thu, giá cước & thời lượng TB theo 24 giờ.
2. `kpi2_top10_pickup_zones.csv`: Top 10 vùng đón khách lớn nhất.
3. `kpi3_top10_od_routes.csv`: Top 10 tuyến hành trình Đón → Trả (Origin–Destination).
4. `kpi4_tip_by_payment_type.csv`: Tỷ trọng thanh toán và tỷ lệ tip ghi nhận (tách bạch Cash và Credit Card).
5. `kpi5_weekday_vs_weekend.csv`: So sánh trung bình ngày thường và cuối tuần.
6. `kpi6_borough_summary.csv`: Tổng hợp hiệu quả vận hành theo Quận (Borough).

### Bước 4 — Phân cụm các vùng taxi bằng K-Means MLlib (Chặng 3)

Chuẩn hóa Z-score (`StandardScaler`) trên 6 đặc trưng vận hành và tự động đánh giá **Silhouette Score** cho `K = 2..6`:

```powershell
docker compose exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /workspace/scripts/04_analytics_clustering.py --months 1
```

Xuất 3 bảng CSV tại `outputs/clusters/`:
1. `kmeans_k_evaluation.csv`: Bảng Silhouette Score & Training Cost (WSSSE) cho `K = 2..6`.
2. `cluster_summary_profiles.csv`: Hồ sơ đặc trưng từng cụm kèm các vùng đại diện tiêu biểu.
3. `zone_cluster_assignments.csv`: Nhãn cụm của toàn bộ các vùng đủ điều kiện phân tích.
