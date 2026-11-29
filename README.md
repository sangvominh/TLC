# Phân tích Dữ liệu NYC Yellow Taxi 2023 (`Processing → Analytics`)

Đồ án học phần **Nhập môn Dữ liệu lớn** — Phụ trách giai đoạn **`Processing → Analytics`** sử dụng **Apache Spark (Spark SQL & PySpark MLlib)** trên cụm Docker Standalone, thực nghiệm trên trọn bộ **12 tháng năm 2023 (`38,310,226` dòng thô → `37,135,667` dòng sạch)**.

## 1. Kiến trúc & Luồng dữ liệu

```text
[Chuẩn bị đầu vào — Input Data Contract]
  01_download_data.py ──► data/raw/*.parquet (12 tháng ~ 606 MB)
                      ──► 02_prepare_input.py ──► data/processed/yellow_2023/pickup_month=1..12 (~845 MB)

[Phạm vi chính của nhóm: Processing → Analytics]
  data/processed/yellow_2023/ + taxi_zone_lookup.csv
        ├──► 03_analytics_kpis.py        (Spark SQL + Broadcast Join + Cache) ──► outputs/kpis/*.csv (7 bảng KPI)
        ├──► 04_analytics_clustering.py  (PySpark MLlib K-Means + Silhouette) ──► outputs/clusters/*.csv (3 bảng)
        └──► 05_benchmark.py             (Spark vs Pandas: 1, 3, 6, 12 tháng) ──► outputs/benchmarks/*.csv
```

## 2. Cấu trúc thư mục

```text
TLC/
├── Dockerfile                     # Mở rộng apache/spark:4.1.4 bổ sung numpy cho PySpark MLlib
├── docker-compose.yml             # Cụm Spark Standalone: 1 Master + 1 Worker (4 cores, 4 GB RAM)
├── requirements.txt               # Thư viện Python trên máy host (cho benchmark Pandas)
├── data/
│   ├── raw/                       # Parquet gốc từ NYC TLC + taxi_zone_lookup.csv
│   └── processed/yellow_2023/     # Parquet sạch phân vùng theo pickup_month=1..12
├── scripts/
│   ├── 00_check_cluster.py        # Kiểm tra kết nối cụm Spark & đọc thử dữ liệu mẫu
│   ├── 01_download_data.py        # Tải tự động dữ liệu các tháng năm 2023 từ NYC TLC
│   ├── 02_prepare_input.py        # Xử lý Schema Drift, lọc 6 quy tắc & xuất Parquet phân vùng
│   ├── 03_analytics_kpis.py       # [Analytics 1] 7 KPI nghiệp vụ bằng Spark SQL + Broadcast Join
│   ├── 04_analytics_clustering.py # [Analytics 2] Phân cụm vùng taxi bằng K-Means (PySpark MLlib)
│   └── 05_benchmark.py            # [Thực nghiệm] So sánh Spark vs Pandas (Thời gian, Throughput, Peak RAM)
├── outputs/
│   ├── input_quality_summary.csv  # Thống kê chất lượng dữ liệu đầu vào (38.31M -> 37.14M dòng)
│   ├── kpis/                      # 7 tệp CSV kết quả KPI nghiệp vụ
│   ├── clusters/                  # 3 tệp CSV đánh giá chọn K và hồ sơ phân cụm vùng taxi
│   └── benchmarks/                # Bảng thực nghiệm mở rộng quy mô spark_vs_pandas_scaling.csv
└── docs/evidence/                 # 6 ảnh chụp thực tế Spark Master UI (:8080) & Spark UI (:4040)
```

## 3. Hướng dẫn chạy từ đầu đến cuối

### Bước 0 — Khởi động và kiểm tra cụm Spark

```powershell
docker compose up -d --build
docker compose exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /workspace/scripts/00_check_cluster.py
```

### Bước 1 — Tải dữ liệu NYC TLC năm 2023

```powershell
python scripts/01_download_data.py --months 1          # Chạy nhanh 1 tháng mẫu có sẵn
python scripts/01_download_data.py --months 1-12       # Tải trọn bộ 12 tháng năm 2023 (~606 MB)
```

### Bước 2 — Chuẩn bị đầu vào chuẩn cho Analytics (`Input Data Contract`)

```powershell
docker compose exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /workspace/scripts/02_prepare_input.py --months 1-12
```

### Bước 3 — Phân tích 7 KPI nghiệp vụ bằng Spark SQL

```powershell
docker compose exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /workspace/scripts/03_analytics_kpis.py --months 1-12
```

### Bước 4 — Phân cụm các vùng taxi bằng K-Means (`PySpark MLlib`)

```powershell
docker compose exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /workspace/scripts/04_analytics_clustering.py --months 1-12
```

### Bước 5 — Thực nghiệm mở rộng quy mô Spark vs Pandas (`1 → 3 → 6 → 12` tháng)

```powershell
.\.venv\Scripts\python.exe scripts/05_benchmark.py --scales 1 3 6 12 --repeats 2
```

## 4. Tóm tắt kết quả thực nghiệm mở rộng (`outputs/benchmarks/spark_vs_pandas_scaling.csv`)

| Số tháng | Dòng sạch | Parquet sạch | Pandas (s) | Pandas Peak RAM | Spark Uncached (s) | Spark Cached (s) | Spark Worker RAM | Khớp số liệu |
|---:|---:|---:|---:|---:|---:|---:|---:|:---:|
| **1 tháng** | 2,993,938 | 68.8 MB | **2.32s** | 1,450.8 MB | 4.16s | 3.06s | 1,111.2 MB | True |
| **3 tháng** | 9,162,743 | 210.8 MB | 5.24s | 3,935.5 MB | 6.09s | **4.46s** | 1,990.6 MB | True |
| **6 tháng** | 19,037,944 | 439.3 MB | 12.69s | 7,364.5 MB | **9.83s** | **5.97s** | 2,474.6 MB | True |
| **12 tháng** | 37,135,667 | 845.5 MB | 33.22s | **14,116.7 MB** | **15.78s** | **11.71s** | **3,040.4 MB** | True |
