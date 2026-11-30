# Phân tích & Khai phá Dữ liệu NYC Yellow Taxi 2023 (`Processing → Analytics`)

Đồ án học phần **Nhập môn Dữ liệu lớn** — Thiết kế, triển khai và kiểm chứng giai đoạn **`Processing → Analytics`** sử dụng **Apache Spark 4.1.4 (Spark SQL & PySpark MLlib)** trên cụm Docker Standalone, thực nghiệm trên trọn bộ **12 tháng năm 2023 (`38,310,226` bản ghi thô → `37,135,667` chuyến hợp lệ, tổng doanh thu \$1.074 tỷ)**.

---

## 1. Định hướng đồ án & Lý do các Quyết định Thiết kế trọng tâm

Đồ án được thiết kế theo nguyên tắc **tinh gọn, đúng ranh giới quy trình và mọi lựa chọn kỹ thuật đều có bằng chứng thực nghiệm**:

### 1.1. Định hướng phạm vi: Khép kín ranh giới `Processing → Analytics`
- **Quyết định**: Tập trung sâu vào đúng 1 quy trình con đã đăng ký là **`Processing → Analytics`**, đồng thời xây dựng riêng bước chuẩn bị hợp đồng dữ liệu đầu vào (`02_prepare_input.py`) tách biệt rõ ràng ở phía trước.
- **Lý do & Ý nghĩa**: Đảm bảo dự án **tự chủ 100%** (người chấm chạy lại được từ dữ liệu công khai mà không phụ thuộc tiến độ nhóm khác), nhưng không bị sa đà vào các thành phần ngoại vi để dồn toàn bộ chiều sâu cho tầng **Analytics**: kết hợp **Phân tích mô tả (7 KPI Spark SQL)** + **Khai phá học máy (K-Means MLlib)** + **Thực nghiệm mở rộng quy mô (1 → 12 tháng)**.

### 1.2. Tại sao chọn NYC Yellow Taxi trọn năm 2023 (12 tháng ~ 38.31 triệu dòng)?
- **Lý do chọn năm 2023**: Là năm đầu tiên giao thông New York phục hồi ổn định trọn vẹn sau đại dịch COVID-19, phản ánh đúng quy luật đi lại đô thị và đủ 4 mùa để phân tích tính chu kỳ (`kpi7`).
- **Ý nghĩa của việc mở rộng lên 12 tháng**: Ở quy mô 1 tháng (~3 triệu dòng, `68.8 MB`), Pandas chạy trên máy cá nhân vẫn nhanh hơn Spark (`2.32s` vs `4.16s`). Chỉ khi mở rộng lên **6–12 tháng (`37.14 triệu` dòng sạch)**, đỉnh RAM của Pandas mới vọt lên **14.12 GB** (gây nghẽn bộ nhớ trên máy 16 GB), qua đó chứng minh **thực chứng** lý do bài toán cần xử lý phân tán bằng Spark (**Volume**), bên cạnh dữ liệu bẩn thực tế (**Veracity**: `3.07%` dòng lỗi) và biến đổi lược đồ (**Variety / Schema Drift**).

### 1.3. Tại sao dùng cụm Spark Standalone trên Docker và KHÔNG dựng HDFS?
- **Quyết định**: Triển khai cụm `spark-master` + `spark-worker` (`4 cores`, `4 GB RAM`, `executor.memory = 3g`) đọc trực tiếp Parquet phân vùng qua Docker Volume dùng chung `/workspace`, lược bỏ `NameNode`/`DataNode` của HDFS.
- **Lý do & Ý nghĩa**: HDFS thuộc giai đoạn `Ingestion → Storage` (ngoài phạm vi nhóm). Trên máy cá nhân 16 GB RAM, bỏ 2 tiến trình JVM của HDFS giúp tiết kiệm **~2 GB RAM** để cấp trực tiếp cho Spark Executor, giảm thời gian khởi động cụm xuống còn vài giây mà vẫn giữ nguyên **100% cơ chế tính toán phân tán, Partition Pruning, DAG và giao diện giám sát Spark UI (`:8080`, `:4040`)**.

### 1.4. Các quyết định xử lý dữ liệu & tối ưu hóa Spark cốt lõi

| Hạng mục | Quyết định kỹ thuật | Lý do & Ý nghĩa thực tiễn |
|---|---|---|
| **Đồng bộ Schema Drift** | Chuẩn hóa riêng từng tệp tháng về đúng 21 cột trước khi gộp `unionByName` | Từ tháng `02/2023`, NYC TLC đổi kiểu vật lý Parquet (`INT64 → INT32`, `DOUBLE → INT64`, `airport_fee → Airport_fee`). Xử lý trước khi gộp giúp đọc mượt cả 12 tháng không lỗi xung đột kiểu. |
| **Lưu trữ đầu vào** | Parquet phân vùng theo `pickup_month` (`dynamic` overwrite) | Kích hoạt đồng thời **Partition Pruning** (chỉ quét đúng tháng cần truy vấn) và **Column Pruning** (chỉ đọc 8–12 cột thay vì 21 cột), giảm hơn 50% lượng đọc đĩa. |
| **Khóa biên thời gian** | Lọc chặt `pickup_month IN target_months` bên cạnh `year = 2023` | Chặn các bản ghi rạng sáng ngày đầu tháng sau lọt vào tệp tháng trước — ngăn lỗi cộng thêm 1 ngày rỗng làm đảo ngược kết luận *Ngày thường vs Cuối tuần* (`kpi5`). |
| **Bảo toàn doanh thu & Tip** | Soft-imputation `passenger_count <= 0 \| > 6 → NULL`; để `NULL` tỷ lệ tip của `Cash` | Không xóa nhầm hàng trăm nghìn chuyến thẻ tín dụng hợp lệ chỉ vì tài xế quên nhập số khách; không gộp tiền mặt (đồng hồ không ghi tip) thành `0%` làm sai lệch hành vi tip (`kpi4`). |
| **Tối ưu kết nối & lặp** | `Broadcast Hash Join` bảng vùng (`12 KB`) + `.cache()` bảng chuyến + `shuffle.partitions = 12` | Tránh Shuffle `37.14 triệu` dòng qua mạng khi JOIN (đặc biệt `kpi3` phải JOIN kép cả điểm đón và trả); nạp RAM Worker 1 lần (`1,532.9 MiB`) giúp mỗi câu SQL sau chỉ mất `0.2s – 3s`; `12` phân vùng khớp bội số `4 cores`, tránh chi phí tạo 200 task nhỏ mặc định. |
| **Khai phá K-Means** | `log10(trip_count)` + `StandardScaler` (Z-score) + chọn $K$ theo **Silhouette Score** | Cân bằng thang đo giữa số lượng chuyến (hàng triệu) và quãng đường/tốc độ (vài chục đơn vị); chọn $K = 3$ (`Silhouette = 0.5634`) bằng thực nghiệm khách quan thay vì chọn cảm tính. |

---

## 2. Sơ đồ luồng dữ liệu & Cấu trúc dự án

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

```text
TLC/
├── Dockerfile                     # Image tlc-spark:4.1.4 (bổ sung numpy cho PySpark MLlib)
├── docker-compose.yml             # Cụm Spark Standalone: 1 Master + 1 Worker (4 cores, 4 GB RAM)
├── requirements.txt               # Thư viện Python máy host phục vụ benchmark Pandas (pandas, pyarrow, psutil)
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

## 3. Danh mục Đầu ra Phân tích (`7 KPI` + `K-Means`) & Ý nghĩa nghiệp vụ

### A. Bộ 7 KPI mô tả bằng Spark SQL (`outputs/kpis/`)
1. **`kpi1_hourly_demand_revenue.csv`** (*Biến động 24 khung giờ*): Xác định giờ cao điểm đón khách (`18h`), đỉnh doanh thu (`17h`), khung ùn tắc nhất (`15h–16h`) và khung cước TB cao nhất đi sân bay sớm (`5h sáng`).
2. **`kpi2_top10_pickup_zones.csv`** (*Top 10 vùng đón khách*): Định vị các điểm nóng cần ưu tiên điều phối xe (dẫn đầu là *JFK Airport*, *Upper East Side South*, *Midtown Center*).
3. **`kpi3_top10_od_routes.csv`** (*Top 10 hành trình Đón → Trả*): Khám phá luồng di chuyển thực tế giữa các cặp vùng (tuyến ngắn dày đặc tại lõi Manhattan).
4. **`kpi4_tip_by_payment_type.csv`** (*Phương thức thanh toán & hành vi Tip*): Đo tỷ trọng không tiền mặt (`79.62%` thẻ tín dụng) và mức tip chuẩn (`22.33%`) tách biệt khỏi giao dịch tiền mặt.
5. **`kpi5_weekday_vs_weekend.csv`** (*Ngày thường vs Cuối tuần*): So sánh nhịp độ đi làm ngày thường (`104,086` chuyến/ngày trên `260` ngày) với nhu cầu giải trí cuối tuần (`95,937` chuyến/ngày trên `105` ngày).
6. **`kpi6_borough_summary.csv`** (*Hiệu quả theo Quận — Borough*): Đối chiếu mô hình "nhiều chuyến ngắn" của *Manhattan* (`88.70%` chuyến, TB `$24.05`) với mô hình "ít chuyến nhưng cước cao chặng dài" của *Queens* (`9.60%` chuyến nhưng chiếm `24.3%` tổng doanh thu, TB `$73.23`).
7. **`kpi7_monthly_trend.csv`** (*Xu hướng mùa vụ 12 tháng*): Nhận diện đỉnh mùa du lịch xuân – thu (tháng 5 & tháng 10 đạt `>$100 triệu`/tháng) và vùng trũng mùa hè (tháng 7–9).

### B. Bộ 3 bảng phân cụm không gian K-Means MLlib (`outputs/clusters/`)
*(Lưu ý: `05_benchmark.py` sử dụng một tập tải đại diện gồm **4 truy vấn cốt lõi** trích từ bộ 7 KPI trên để đối sánh công bằng tốc độ & bộ nhớ giữa Spark và Pandas).*
- **`kmeans_k_evaluation.csv`**: Bảng đo `Silhouette Score` & `WSSSE` cho $K \in \{2..6\}$ (chứng minh $K = 3$ tối ưu với `0.5634`).
- **`cluster_summary_profiles.csv`** & **`zone_cluster_assignments.csv`**: Tự động gom `243` vùng thành 3 hình mẫu chiến lược: *Lõi trung tâm Manhattan ùn tắc chặng ngắn* (`95` vùng) — *Cửa ngõ sân bay & trục cao tốc cước cao* (`38` vùng) — *Vành đai dân cư ngoại vi đi làm ngày thường* (`110` vùng).

---

## 4. Cài đặt môi trường & Hướng dẫn chạy

### 4.1. Yêu cầu tiên quyết & Khởi tạo môi trường Python (`.venv`)
1. Cài đặt và bật **Docker Desktop** (cụm Spark cùng toàn bộ bước xử lý chính chạy trong Docker).
2. Cài đặt **Python 3.10+** trên máy host và tạo môi trường ảo `.venv` (dùng cho script tải dữ liệu và chạy đối chứng Pandas trong `05_benchmark.py`):

- **Trên Windows PowerShell**:
  ```powershell
  python -m venv .venv
  .\.venv\Scripts\Activate.ps1
  python -m pip install --upgrade pip
  pip install -r requirements.txt
  ```
  *(Nếu PowerShell báo chặn quyền chạy script kích hoạt, có thể cài thẳng không cần activate bằng lệnh: `.\.venv\Scripts\python.exe -m pip install -r requirements.txt`).*

- **Trên Git Bash / Linux / macOS**:
  ```bash
  python3 -m venv .venv
  source .venv/bin/activate
  pip install --upgrade pip
  pip install -r requirements.txt
  ```

### 4.2. Chạy tự động toàn bộ quy trình bằng 1 câu lệnh

- **Windows PowerShell**:
  ```powershell
  .\run_pipeline.ps1                        # Chạy nhanh tháng mẫu 2023-01 có sẵn (~1 phút)
  .\run_pipeline.ps1 -Months "1-12"         # Tải và chạy trọn bộ 12 tháng năm 2023 (~5-7 phút)
  .\run_pipeline.ps1 -Months "1-12" -WithBenchmark
  ```

- **Git Bash / Linux / macOS**:
  ```bash
  bash run_pipeline.sh                      # Chạy nhanh tháng mẫu 2023-01 có sẵn
  bash run_pipeline.sh 1-12                 # Tải và chạy trọn bộ 12 tháng năm 2023
  bash run_pipeline.sh 1-12 --benchmark     # Kèm thực nghiệm mở rộng Spark vs Pandas
  ```

### 4.3. Chạy từng bước độc lập (Dùng khi demo hoặc kiểm tra từng thành phần)

```powershell
# 0. Khởi động cụm và kiểm tra kết nối Spark (Web UI tại http://localhost:8080)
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

# 5. Chạy thực nghiệm mở rộng Spark vs Pandas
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

Xem khung báo cáo 9 chương điền sẵn số liệu thật, ma trận lập luận thiết kế, phân công thành viên và hướng dẫn đọc 6 ảnh chụp Spark UI tại [docs/REPORT_BLUEPRINT.md](docs/REPORT_BLUEPRINT.md).
