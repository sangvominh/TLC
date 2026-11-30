# Phân tích & Khai phá Dữ liệu NYC Yellow Taxi 2023 (`Processing → Analytics`)

Đồ án học phần **Nhập môn Dữ liệu lớn** — Thiết kế và triển khai giai đoạn **`Processing → Analytics`** bằng **Apache Spark 4.1.4 (Spark SQL & PySpark MLlib)** trên cụm Docker Standalone, kiểm chứng trên trọn bộ **12 tháng năm 2023 (`38,310,226` bản ghi thô → `37,135,667` chuyến hợp lệ, tổng doanh thu `\$1.074 tỷ`)**.

---

## 1. Sơ đồ luồng dữ liệu & Phạm vi thực hiện

```text
[Bước chuẩn bị đầu vào — Giả lập đầu ra của Processing]
  01_download_data.py ──► data/raw/*.parquet (12 tháng ~ 606 MB)
                      ──► 02_prepare_input.py (Xử lý Schema Drift & 6 quy tắc lọc)
                      ──► data/processed/yellow_2023/pickup_month=1..12 (~845.5 MB Parquet)

[Phạm vi chính của nhóm: Processing → Analytics]
  data/processed/yellow_2023/ + taxi_zone_lookup.csv (265 vùng ~ 12 KB)
        ├──► 03_analytics_kpis.py        (Spark SQL + Cache + Broadcast Join) ──► outputs/kpis/*.csv (7 bảng KPI)
        ├──► 04_analytics_clustering.py  (PySpark MLlib K-Means + Silhouette) ──► outputs/clusters/*.csv (3 bảng)
        └──► 05_benchmark.py             (Spark vs Pandas: 1, 3, 6, 12 tháng) ──► outputs/benchmarks/*.csv
```

---

## 2. Cấu trúc dự án

```text
TLC/
├── Dockerfile                     # Image tlc-spark:4.1.4 (bổ sung numpy cho PySpark MLlib)
├── docker-compose.yml             # Cụm Spark Standalone: 1 Master + 1 Worker (4 cores, 4 GB RAM)
├── requirements.txt               # Thư viện Python máy host phục vụ đối chứng Pandas (pandas, pyarrow)
├── run_pipeline.ps1               # Chạy tự động toàn bộ quy trình bằng 1 lệnh (Windows PowerShell)
├── run_pipeline.sh                # Chạy tự động toàn bộ quy trình bằng 1 lệnh (Git Bash / Linux)
├── data/
│   ├── raw/                       # Tệp Parquet gốc từ NYC TLC (có sẵn mẫu 2023-01) + taxi_zone_lookup.csv
│   └── processed/yellow_2023/     # Đầu vào chuẩn của Analytics (Parquet phân vùng theo pickup_month)
├── scripts/
│   ├── 00_check_cluster.py        # Kiểm tra kết nối cụm Spark & đọc thử dữ liệu mẫu
│   ├── 01_download_data.py        # Tải tự động dữ liệu các tháng bất kỳ năm 2023 từ NYC TLC
│   ├── 02_prepare_input.py        # Đồng bộ Schema Drift, lọc 6 quy tắc & ghi Parquet phân vùng
│   ├── 03_analytics_kpis.py       # [Analytics 1] Tính 7 KPI nghiệp vụ bằng Spark SQL + Broadcast Join
│   ├── 04_analytics_clustering.py # [Analytics 2] Phân cụm vùng taxi bằng K-Means (PySpark MLlib)
│   └── 05_benchmark.py            # [Thực nghiệm] Đo Thời gian, Throughput & Peak RAM (Spark vs Pandas)
├── outputs/
│   ├── input_quality_summary.csv  # Thống kê làm sạch đầu vào (38.31M -> 37.14M dòng)
│   ├── kpis/                      # 7 tệp CSV kết quả KPI nghiệp vụ năm 2023
│   ├── clusters/                  # 3 tệp CSV đánh giá chọn K và hồ sơ phân cụm 243 vùng taxi
│   └── benchmarks/                # Bảng kết quả mở rộng quy mô spark_vs_pandas_scaling.csv
└── docs/
    ├── REPORT_BLUEPRINT.md        # Khung báo cáo 9 chương điền sẵn số liệu thật & phân công nhóm
    └── evidence/                  # 6 ảnh chụp thực tế Spark Master UI (:8080) & Spark UI (:4040)
```

---

## 3. Chạy nhanh bằng 1 câu lệnh (Tái lập tự động)

Yêu cầu: **Docker Desktop** đang bật và **Python 3.10+**.

- **Trên Windows PowerShell**:
  ```powershell
  .\run_pipeline.ps1                        # Chạy nhanh tháng mẫu 2023-01 có sẵn (~1 phút)
  .\run_pipeline.ps1 -Months "1-12"         # Tải và chạy trọn bộ 12 tháng năm 2023 (~5-7 phút)
  .\run_pipeline.ps1 -Months "1-12" -WithBenchmark
  ```

- **Trên Git Bash / Linux / macOS**:
  ```bash
  bash run_pipeline.sh                      # Chạy nhanh tháng mẫu 2023-01 có sẵn
  bash run_pipeline.sh 1-12                 # Tải và chạy trọn bộ 12 tháng năm 2023
  bash run_pipeline.sh 1-12 --benchmark     # Kèm thực nghiệm mở rộng Spark vs Pandas
  ```

---

## 4. Chạy từng bước độc lập (Dùng khi demo hoặc kiểm tra từng thành phần)

```powershell
# 0. Khởi động cụm và kiểm tra kết nối Spark
docker compose up -d --build
docker compose exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /workspace/scripts/00_check_cluster.py

# 1. Tải dữ liệu từ NYC TLC (ví dụ: 1, 1-3, 1-6 hoặc 1-12)
python scripts/01_download_data.py --months 1-12

# 2. Chuẩn bị Parquet sạch phân vùng theo tháng
docker compose exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /workspace/scripts/02_prepare_input.py --months 1-12

# 3. Phân tích 7 KPI bằng Spark SQL (thêm --hold-ui 60 nếu cần mở http://localhost:4040 chụp ảnh)
docker compose exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /workspace/scripts/03_analytics_kpis.py --months 1-12

# 4. Phân cụm vùng taxi bằng K-Means MLlib
docker compose exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /workspace/scripts/04_analytics_clustering.py --months 1-12

# 5. Chạy thực nghiệm mở rộng Spark vs Pandas (cài pandas, pyarrow theo requirements.txt nếu chưa có .venv)
.\.venv\Scripts\python.exe scripts/05_benchmark.py --scales 1 3 6 12 --repeats 2
```

Khi không sử dụng cụm Docker nữa, tắt bằng: `docker compose down`.

---

## 5. Kết quả thực nghiệm nổi bật (`outputs/benchmarks/spark_vs_pandas_scaling.csv`)

| Quy mô | Số dòng sạch | Parquet sạch | Pandas (s) | Pandas Peak RAM | Spark Uncached (s) | Spark Cached (s) | Spark Worker RAM | Khớp số liệu |
|---:|---:|---:|---:|---:|---:|---:|---:|:---:|
| **1 tháng** | 2,993,938 | 68.8 MB | **2.32s** | 1,450.8 MB | 4.16s | 3.06s | 1,111.2 MB | `True` |
| **3 tháng** | 9,162,743 | 210.8 MB | 5.24s | 3,935.5 MB | 6.09s | **4.46s** | 1,990.6 MB | `True` |
| **6 tháng** | 19,037,944 | 439.3 MB | 12.69s | 7,364.5 MB | **9.83s** | **5.97s** | 2,474.6 MB | `True` |
| **12 tháng** | 37,135,667 | 845.5 MB | 33.22s | **14,116.7 MB** | **15.78s** | **11.71s** | **3,040.4 MB** | `True` |

Xem hướng dẫn chi tiết cách viết báo cáo 9 chương, phân tích từng KPI/Cụm K-Means và giải thích 6 ảnh chụp Spark UI tại [docs/REPORT_BLUEPRINT.md](docs/REPORT_BLUEPRINT.md).
