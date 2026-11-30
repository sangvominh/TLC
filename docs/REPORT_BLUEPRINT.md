# KHUNG NỘI DUNG BÁO CÁO ĐỒ ÁN HỌC PHẦN NHẬP MÔN DỮ LIỆU LỚN

> **Hướng dẫn sử dụng cho nhóm**: Tài liệu này bám sát 100% cấu trúc 9 chương tại **Mục 6.1 của Đề bài**, đã điền sẵn **toàn bộ số liệu thực nghiệm thật trên 12 tháng năm 2023 (`38,310,226` dòng)**, ma trận lập luận thiết kế, sơ đồ kiến trúc và hướng dẫn giải thích từng ảnh chụp Spark UI. Các thành viên chỉ cần chia chương theo bảng phân công ở Phụ lục, triển khai lời văn chi tiết sang Word/LaTeX (~25–30 trang A4) và chèn các bảng/ảnh có sẵn trong `outputs/` và `docs/evidence/`.

---

## TRANG BÌA & TÓM TẮT (ABSTRACT)

- **Tên đề tài gợi ý**: *Thiết kế và Triển khai Quy trình Khai phá & Phân tích Dữ liệu lớn cho Hệ thống Vận tải NYC Yellow Taxi 2023 sử dụng Apache Spark SQL và PySpark MLlib (`Processing → Analytics`)*
- **Quy trình phụ trách**: **`Processing → Analytics`** (hoạt động độc lập, tự chuẩn bị đầu vào chuẩn hóa từ dữ liệu công khai NYC TLC).

### Tóm tắt mẫu (~200 từ — đúng chuẩn 150–250 từ của đề bài)
Đồ án tập trung thiết kế, triển khai và kiểm chứng giai đoạn **`Processing → Analytics`** trong quy trình xử lý dữ liệu lớn trên tập dữ liệu thực tế hành trình taxi vàng thành phố New York (**NYC Yellow Taxi**) trọn năm **2023**. Từ **38,310,226** bản ghi gốc (~606 MB Parquet nén), nhóm xây dựng hợp đồng dữ liệu đầu vào (Input Data Contract) xử lý vấn đề bất đồng nhất lược đồ (Schema Drift) và loại bỏ **1,174,559** bản ghi nhiễu (**3.07%**), thu được **37,135,667** chuyến hợp lệ phân vùng theo tháng (~845.5 MB Parquet, tổng doanh thu **\$1.074 tỷ**). Trên cụm **Apache Spark 4.1.4 Standalone** triển khai bằng Docker, nhóm áp dụng các kỹ thuật tối ưu hóa gồm *Partition Pruning*, *Column Pruning*, *In-Memory Caching* và *Broadcast Hash Join* để thực hiện hai nhánh phân tích: (1) Hệ thống **7 chỉ số KPI nghiệp vụ** bằng Spark SQL theo chiều thời gian, không gian, tuyến đường Origin–Destination và hành vi thanh toán; (2) Mô hình học không giám sát **K-Means Clustering (PySpark MLlib)** kết hợp chuẩn hóa Z-score và đánh giá chỉ số *Silhouette* (`0.5634` với `K = 3`), phân tách 243 vùng đô thị thành 3 nhóm vận hành đặc trưng. Thực nghiệm mở rộng quy mô từ 1 đến 12 tháng chứng minh rõ điểm giao cắt hiệu năng: ở mốc 12 tháng, Spark nhanh gấp **2.1–2.8 lần** so với Pandas (`15.78s` / `11.71s` so với `33.22s`) đồng thời giữ bộ nhớ Worker ổn định ở **3.04 GB** so với đỉnh **14.12 GB RAM** của Pandas.

---

## CHƯƠNG 1. GIỚI THIỆU

1. **Bối cảnh bài toán**: Hệ thống giao thông đô thị lớn như New York phát sinh hàng chục triệu chuyến taxi mỗi năm. Việc khai thác dữ liệu lịch sử để nắm bắt quy luật giờ cao điểm, điểm nóng đón trả khách, hành vi chi trả và phân loại vùng hoạt động có ý nghĩa trực tiếp cho điều phối đội xe và quy hoạch giao thông.
2. **Phạm vi thực hiện (`Processing → Analytics` — Mục 5.1)**:
   - **Điểm bắt đầu (Ranh giới vào)**: Dữ liệu chuyến đi đã qua bước làm sạch, chuẩn hóa kiểu dữ liệu và tổ chức phân vùng theo tháng (`data/processed/yellow_2023/pickup_month=1..12`) cùng bảng danh mục 265 vùng đô thị (`taxi_zone_lookup.csv`). *(Do nhóm thực hiện độc lập không phụ thuộc nhóm trước, nhóm xây dựng thêm script tiền xử lý `02_prepare_input.py` đóng vai trò giả lập đầu ra chuẩn của giai đoạn `Storage → Processing`).*
   - **Điểm kết thúc (Ranh giới ra)**: Bộ **7 bảng KPI** định dạng CSV chuẩn có header (`outputs/kpis/*.csv`) và **3 bảng phân cụm không gian đô thị** (`outputs/clusters/*.csv`), sẵn sàng làm đầu vào trực tiếp cho giai đoạn tiếp theo là `Analytics → Presentation` (Power BI / Superset / Grafana).
3. **Câu hỏi kỹ thuật & nghiệp vụ cần giải quyết**:
   - *Kỹ thuật*: Khi nào xử lý phân tán bằng Apache Spark vượt qua xử lý đơn máy bằng Pandas về thời gian và giới hạn bộ nhớ RAM? Làm thế nào tối ưu phép kết nối (JOIN) giữa bảng sự kiện 37.14 triệu dòng với bảng chiều 265 dòng mà không gây nghẽn mạng (Shuffle)?
   - *Nghiệp vụ*: Cấu trúc nhu cầu – doanh thu biến động ra sao theo giờ, ngày trong tuần và mùa vụ 12 tháng? Các vùng hoạt động taxi tại NYC có thể gom thành những hình mẫu vận hành tự nhiên nào?

---

## CHƯƠNG 2. CƠ SỞ LÝ THUYẾT VÀ CÔNG NGHỆ LIÊN QUAN

*(Lưu ý đề bài: chỉ trình bày kiến thức dùng trực tiếp trong đồ án, không chép lý thuyết lan man)*
1. **Kiến trúc Apache Spark Standalone**: Vai trò của `Driver` (biên dịch DAG, lập lịch), `Master` (quản lý tài nguyên cụm `:7077` / `:8080`) và `Worker / Executor` (thực thi song song các Task trên các phân vùng dữ liệu trong RAM).
2. **Định dạng lưu trữ cột Apache Parquet & cơ chế đẩy điều kiện**:
   - Lưu trữ hướng cột (Columnar Storage) cho phép **Projection Pushdown (Column Pruning)** — chỉ giải nén đúng 8–12 cột phục vụ phân tích thay vì đọc toàn bộ 21 cột.
   - Tổ chức thư mục phân vùng `pickup_month=M` cho phép **Partition Pruning** — bỏ qua toàn bộ thư mục của các tháng không nằm trong truy vấn.
3. **Tối ưu hóa truy vấn với Spark SQL Catalyst Optimizer**:
   - **Broadcast Hash Join**: Cơ chế phát tán bảng nhỏ (`taxi_zone_lookup.csv`, 12 KB) tới bộ nhớ mọi Executor để thực hiện phép nối cục bộ với bảng lớn (`37.14 triệu` dòng), triệt tiêu hoàn toàn bước *SortMergeJoin Shuffle* tốn kém.
   - **In-Memory Caching (`.cache()`)**: Giữ bảng trung gian đã lọc cột trong RAM phân tán (`1,532.9 MiB` trên 11 phân vùng) để tái sử dụng cho chuỗi 7 câu truy vấn KPI liên tiếp.
4. **Phân cụm K-Means phân tán trong PySpark MLlib**:
   - Tại sao bắt buộc phải biến đổi `log10(trip_count)` (xử lý phân phối lệch phải cực mạnh giữa Manhattan và ngoại ô) và chuẩn hóa **Z-score (`StandardScaler`: $\mu = 0, \sigma = 1$)** trước khi tính khoảng cách Euclid.
   - Công thức và ý nghĩa của **WSSSE (Within Set Sum of Squared Errors)** và hệ số **Silhouette** ($s \in [-1, 1]$) dùng để chọn số cụm $K$ khách quan.

---

## CHƯƠNG 3. DỮ LIỆU VÀ YÊU CẦU (MỤC 5.2, 5.3, 5.4)

### 3.1. Nguồn dữ liệu & Đặc trưng Dữ liệu lớn (3 chữ V)
- **Nguồn**: Cổng dữ liệu mở chính thức của Ủy ban Taxi & Limousine TP. New York ([NYC TLC Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page)), gồm 12 tệp `yellow_tripdata_2023-01..12.parquet` và `taxi_zone_lookup.csv`.
- **Chứng minh 3 đặc trưng Big Data**:
  1. **Volume (Khối lượng)**: Cả năm 2023 gồm **38,310,226 bản ghi** (~`606.3 MB` Parquet nén gốc; `845.5 MB` Parquet sau bổ sung cột đặc trưng). Khi giải nén vào bộ nhớ và thực hiện phép nối bảng vùng bằng Pandas, đỉnh bộ nhớ vọt lên tới **14,116.7 MB (~14.12 GB)** — tiệm cận giới hạn vật lý của máy cá nhân 16 GB RAM.
  2. **Veracity (Độ xác thực)**: Dữ liệu thu thập từ thiết bị đồng hồ/GPS thực tế chứa **1,174,559 dòng lỗi (3.07%)**: thời gian trả khách trước hoặc bằng lúc đón, chuyến kéo dài hàng chục giờ do quên tắt đồng hồ, quãng đường âm hoặc hàng trăm nghìn dặm, cước âm do hoàn tiền/tranh chấp, số khách bằng 0, và bản ghi rò rỉ sang tháng/năm khác (như năm 2008 hoặc rạng sáng đầu tháng kế tiếp).
  3. **Variety & Schema Drift (Tính đa dạng & Trôi lược đồ)**: Kết hợp dữ liệu giao dịch thời gian–không gian–tài chính với dữ liệu danh mục địa lý CSV. Đặc biệt, khảo sát thực tế 12 tệp năm 2023 phát hiện hiện tượng **Schema Drift**: tệp tháng `01/2023` lưu `VendorID, PULocationID, DOLocationID` kiểu `INT64`, `passenger_count, RatecodeID` kiểu `DOUBLE` và tên cột `airport_fee`; trong khi từ tháng `02–12/2023` đổi sang `INT32`, `INT64` và `Airport_fee` (viết hoa chữ `A`). Nếu đọc gộp thô không qua bước chuẩn hóa hợp đồng dữ liệu sẽ gây lỗi bộ đọc vector hóa của Spark.

### 3.2. Hợp đồng dữ liệu Đầu vào (Input Data Contract) của Analytics
Bảng Parquet phân vùng tại `data/processed/yellow_2023/pickup_month=1..12` gồm **21 trường chuẩn hóa**:
- Định danh & phân loại (`INT`): `VendorID`, `RatecodeID`, `payment_type`, `passenger_count` *(giá trị $\le 0$ hoặc $>6$ chuyển thành `NULL` để không làm mất doanh thu hợp lệ)*, `PULocationID`, `DOLocationID`.
- Thời gian: `tpep_pickup_datetime` (`TIMESTAMP_NTZ`), `tpep_dropoff_datetime` (`TIMESTAMP_NTZ`), `pickup_date` (`DATE`), `pickup_hour` (`INT` 0–23), `is_weekend` (`BOOLEAN`), `pickup_month` (`INT` 1–12 — khóa phân vùng).
- Đo lường & tài chính (`DOUBLE`): `trip_distance`, `trip_duration_min`, `speed_mph`, `fare_amount`, `tip_amount`, `tolls_amount`, `congestion_surcharge`, `airport_fee`, `total_amount`.

### 3.3. Đầu ra (Output Contract)
- **7 tệp CSV KPI** tại `outputs/kpis/`: `kpi1_hourly_demand_revenue.csv`, `kpi2_top10_pickup_zones.csv`, `kpi3_top10_od_routes.csv`, `kpi4_tip_by_payment_type.csv`, `kpi5_weekday_vs_weekend.csv`, `kpi6_borough_summary.csv`, `kpi7_monthly_trend.csv`.
- **3 tệp CSV Phân cụm MLlib** tại `outputs/clusters/`: `kmeans_k_evaluation.csv`, `cluster_summary_profiles.csv`, `zone_cluster_assignments.csv`.
- **1 tệp CSV Benchmark** tại `outputs/benchmarks/spark_vs_pandas_scaling.csv`.

---

## CHƯƠNG 4. THIẾT KẾ HỆ THỐNG (MỤC 5.5, 5.6)

### 4.1. Sơ đồ luồng dữ liệu & kiến trúc triển khai

```mermaid
flowchart LR
    subgraph Prep["Tiền xử lý (Giả lập đầu ra Processing)"]
        RAW["NYC TLC 2023 Raw<br/>(12 Parquet ~ 606 MB)"] --> S2["02_prepare_input.py<br/>(Xử lý Schema Drift & 6 quy tắc lọc)"]
        S2 --> PROC["Parquet Sạch Phân vùng<br/>pickup_month=1..12 (845.5 MB)"]
    end

    subgraph Core["Phạm vi chính: Processing -> Analytics (Cụm Spark Docker)"]
        ZONE["taxi_zone_lookup.csv<br/>(265 vùng ~ 12 KB)"]
        PROC --> S3["03_analytics_kpis.py<br/>(Spark SQL + Cache + Broadcast Join)"]
        ZONE --> S3
        PROC --> S4["04_analytics_clustering.py<br/>(StandardScaler + K-Means MLlib)"]
        ZONE --> S4
        PROC --> S5["05_benchmark.py<br/>(Spark vs Pandas: 1, 3, 6, 12 tháng)"]
        ZONE --> S5
    end

    S3 --> OUT1["outputs/kpis/*.csv<br/>(7 bảng KPI)"]
    S4 --> OUT2["outputs/clusters/*.csv<br/>(Hồ sơ & Nhãn cụm)"]
    S5 --> OUT3["outputs/benchmarks/*.csv<br/>(Time, Throughput, Peak RAM)"]
```

### 4.2. Ma trận Lập luận các Quyết định Thiết kế, Định hướng & Ý nghĩa (Trọng tâm chấm điểm của Giảng viên)

> **Lưu ý khi viết Chương 4**: Đề bài quy định rõ *"Các quyết định kỹ thuật quan trọng phải có lập luận của nhóm: vì sao chọn công nghệ, cấu hình, schema và cách đánh giá"*. Dùng bảng dưới đây để triển khai thành các tiểu mục lập luận chặt chẽ:

| Quyết định của nhóm | Phương án thay thế đã cân nhắc & loại bỏ | Lý do kỹ thuật lựa chọn | Ý nghĩa thực tiễn đối với đồ án |
|---|---|---|---|
| **1. Phạm vi `Processing → Analytics` độc lập khép kín** | Ôm cả `Ingestion → Storage` (Kafka/HDFS) hoặc phụ thuộc dữ liệu từ nhóm trước | Tách riêng script `02_prepare_input.py` tạo *Input Data Contract* giúp giữ đúng ranh giới môn học mà không bị tắc tiến độ | Hệ thống tái lập độc lập 100% từ dữ liệu gốc công khai, dồn toàn bộ chiều sâu cho SQL KPI + MLlib + Benchmark |
| **2. Dữ liệu Yellow Taxi trọn 12 tháng năm 2023 (`38.31M` dòng)** | Dùng năm 2020–2021 hoặc chỉ chạy 1 tháng mẫu (`~3M` dòng) | 2020–2021 nhiễu giãn cách xã hội; 1 tháng (`68.8 MB`) quá nhỏ khiến Pandas vẫn nhanh hơn Spark | Đủ 4 mùa phân tích chu kỳ (`kpi7`) và đủ lớn (`14.12 GB` Peak RAM ở Pandas) để chứng minh thuyết phục nhu cầu Big Data |
| **3. Cụm Spark Standalone trên Docker, KHÔNG dựng HDFS** | Chạy kèm Hadoop `NameNode` + `DataNode` trên cùng máy cá nhân | HDFS thuộc giai đoạn `Storage`; 2 JVM của HDFS ngốn ~2 GB RAM và gây trễ safe-mode trên máy 16 GB RAM | Dồn trọn `3 GiB` RAM cho Spark Executor xử lý mượt `37.14M` dòng trong `12–16s`, vẫn bảo toàn 100% DAG phân tán & Spark UI |
| **4. Đồng bộ Schema Drift từng tháng trước khi `unionByName`** | Đọc gộp trực tiếp `spark.read.parquet(*all_12_files)` | Từ tháng `02/2023`, NYC TLC đổi kiểu vật lý `INT64 → INT32`, `DOUBLE → INT64` và tên cột `airport_fee → Airport_fee` | Tránh lỗi sập bộ đọc Parquet vector hóa khi mở rộng từ 1 tháng lên cả năm; đảm bảo tính nhất quán lược đồ |
| **5. Lưu Parquet phân vùng `pickup_month` (`dynamic` overwrite)** | Lưu CSV phẳng hoặc 1 khối Parquet không phân vùng | Kết hợp lưu trữ hướng cột và cây thư mục tháng | Kích hoạt cả **Partition Pruning** và **Column Pruning** (chỉ đọc 8–12/21 cột), giảm hơn 50% chi phí I/O |
| **6. Khóa biên tháng + Soft-imputation `passenger_count` + Tách `Cash` ở Tip** | Chỉ lọc `year = 2023`; xóa dòng `passenger_count = 0`; tính tip `Cash = 0%` | Lọc chặt `pickup_month IN target_months`; gán `NULL` cho số khách bất thường; để trống tỷ lệ tip tiền mặt | Ngăn rò rỉ ngày đầu tháng sau làm đảo kết luận `kpi5`; bảo toàn hàng chục triệu USD doanh thu thẻ; phản ánh trung thực nghiệp vụ POS |
| **7. `Broadcast Hash Join` + `.cache()` + `shuffle.partitions = 12`** | Để mặc định `SortMergeJoin`, đọc lại đĩa mỗi câu SQL và `200` partitions | Bảng vùng chỉ `12 KB` (`265 dòng`); bảng chuyến sau cắt cột gọn `1,532.9 MiB` vừa khít RAM Worker `4 cores` | Phát tán bảng vùng chỉ mất `5 ms`, `spill size = 0 B`, giảm mỗi truy vấn KPI xuống `0.2s – 3s`, bỏ chi phí tạo 200 task nhỏ |
| **8. Kết hợp 7 KPI Spark SQL + Phân cụm K-Means (`log10` + Z-score + Silhouette)** | Chỉ viết vài câu `GROUP BY` hoặc chọn bừa số cụm $K$ | SQL trả lời thống kê mô tả đơn chiều; K-Means chuẩn hóa thang đo đa chiều và đo `Silhouette` cho $K \in \{2..6\}$ | Vừa có bộ chỉ số điều hành tường minh, vừa tự động phát hiện 3 vùng chiến lược đô thị ($K = 3, s = 0.5634$) có cơ sở toán học |
| **9. Benchmark đa mốc (`1, 3, 6, 12` tháng) trên tải thật 4 truy vấn + đo Peak RAM OS** | Chỉ đo đọc 1 cột trên 1 tháng duy nhất | Tách Pandas sang tiến trình con cô lập đọc `K32GetProcessMemoryInfo`, đối chiếu khớp tổng dòng & doanh thu với Spark | Chỉ ra trung thực vùng Pandas thắng (1 tháng), điểm giao cắt (3–6 tháng) và vùng Spark vượt trội ở 12 tháng (`2.8x` nhanh hơn, `4.6x` ít RAM hơn) |

---

## CHƯƠNG 5. CÀI ĐẶT VÀ TRIỂN KHAI

Trình bày chức năng gọn rõ của 6 tệp mã nguồn trong `scripts/`:
1. `00_check_cluster.py`: Xác minh kết nối cụm `spark://spark-master:7077`, kiểm tra số core song song và schema gốc.
2. `01_download_data.py`: Tải tự động 12 tháng từ CloudFront NYC TLC qua cơ chế tệp tạm `.part` an toàn.
3. `02_prepare_input.py`: Chuẩn hóa từng tháng xử lý Schema Drift, lọc 6 quy tắc hợp lệ (đặc biệt khóa chặt `F.month(pickup).isin(target_months)` để chặn rò rỉ ngày biên tháng), ghi phân vùng động `partitionOverwriteMode=dynamic`.
4. `03_analytics_kpis.py`: Cắt gọn 12 cột, `.cache()` bảng `trips`, `broadcast(zones)` và thực thi **7 truy vấn Spark SQL**.
5. `04_analytics_clustering.py`: Pipeline `VectorAssembler → StandardScaler → KMeans (K=2..6) → ClusteringEvaluator`.
6. `05_benchmark.py`: Chạy đối chứng Pandas (tiến trình con cô lập đo `PeakWorkingSetSize / PeakPagefileUsage` qua Win32 API `K32GetProcessMemoryInfo`) và Spark (đo cả Uncached và Cached kèm lấy mẫu RAM cgroup của container Worker) trên tập tải đại diện 4 truy vấn cốt lõi, kiểm tra khớp tổng số dòng và doanh thu (`math.isclose`).

---

## CHƯƠNG 6. THỰC NGHIỆM, PHÂN TÍCH KẾT QUẢ VÀ ĐÁNH GIÁ

### 6.1. Kịch bản & Kết quả Thực nghiệm Mở rộng Quy mô (Spark vs Pandas)
- **Môi trường đo**: Máy cá nhân Windows 16 GB RAM; Pandas `3.1.1` + PyArrow `26.0.1` chạy trực tiếp trên host; Spark `4.1.4` chạy trên cụm Docker (`1 Worker`, `4 cores`, `3 GiB` Executor). Workload đồng nhất: đọc 8 cột từ Parquet phân vùng + nối bảng vùng + chạy tập tải đại diện 4 nhóm truy vấn cốt lõi (`repeats = 2`).
- **Bảng số liệu thực nghiệm** (`outputs/benchmarks/spark_vs_pandas_scaling.csv`):

| Mốc quy mô | Số dòng sạch | Dung lượng Parquet | Pandas (giây) | Pandas Peak RAM | Spark Uncached (giây) | Spark Cached (giây) | Spark Worker RAM | Khớp kết quả |
|---:|---:|---:|---:|---:|---:|---:|---:|:---:|
| **1 tháng** | 2,993,938 | 68.8 MB | **2.323s** | 1,450.8 MB | 4.162s | 3.063s | 1,111.2 MB | Đạt |
| **3 tháng** | 9,162,743 | 210.8 MB | 5.240s | 3,935.5 MB | 6.094s | **4.460s** | 1,990.6 MB | Đạt |
| **6 tháng** | 19,037,944 | 439.3 MB | 12.691s | 7,364.5 MB | **9.826s** | **5.970s** | 2,474.6 MB | Đạt |
| **12 tháng** | 37,135,667 | 845.5 MB | 33.220s | **14,116.7 MB** | **15.780s** | **11.713s** | **3,040.4 MB** | Đạt |

- **Nhận xét kỹ thuật sâu**:
  - *Tại mốc 1 tháng*: Pandas nhanh hơn (`2.32s` vs `4.16s`) do chi phí lập lịch task phân tán và tuần tự hóa kết quả của Spark lớn hơn lợi ích chia nhỏ dữ liệu 68.8 MB.
  - *Điểm giao cắt (3–6 tháng)*: Ở 3 tháng, Spark Cached đã vượt Pandas (`4.46s` vs `5.24s`). Từ 6 tháng (`19.04M` dòng), ngay cả Spark đọc trực tiếp từ đĩa (Uncached `9.83s`) cũng vượt Pandas (`12.69s`).
  - *Tại mốc cả năm 12 tháng (`37.14M` dòng)*: Thao tác `trips.merge(zones)` trong Pandas nhân bản bảng dữ liệu trong RAM làm đỉnh bộ nhớ chạm **14.12 GB**, gây phân trang ổ cứng (page swapping) khiến thời gian tăng vọt phi tuyến tính lên **33.22s** (throughput tụt từ `1.75M` xuống `1.12M` dòng/giây). Ngược lại, Spark thực hiện *Broadcast Hash Join* theo luồng phân vùng nên Worker giữ bộ nhớ phẳng ở **3.04 GB** (thấp hơn **4.6 lần**) và đạt tốc độ nhanh gấp **2.1 lần** (Uncached) đến **2.84 lần** (Cached — throughput **3.17 triệu dòng/giây**).

### 6.2. Diễn giải Kết quả 7 KPI Nghiệp vụ Năm 2023 (`37,135,667` chuyến)
*(Tách đủ 7 tiểu mục tương ứng 1–1 với 7 tệp CSV trong `outputs/kpis/`)*
1. **KPI 1 — Biến động nhu cầu & doanh thu theo 24 khung giờ (`kpi1_hourly_demand_revenue.csv`)**: Đỉnh nhu cầu rơi vào **18h** (`2,626,649` chuyến), đỉnh doanh thu vào **17h** (`$75.57 triệu`); khung **15h–16h** ùn tắc nhất (`19.49 phút`/chuyến). Đáy nhu cầu lúc **4h sáng** (`199,761` chuyến), nhưng **5h sáng** có giá cước TB cao nhất ngày (**`$28.11`**) do tỷ trọng lớn khách đi sân bay sớm.
2. **KPI 2 — Top 10 vùng đón khách sôi động nhất (`kpi2_top10_pickup_zones.csv`)**: **JFK Airport** dẫn đầu toàn NYC với `1,910,538` chuyến và doanh thu kỷ lục `$155.38 triệu` (cước TB `$63.69`, cự ly `16.07 dặm`), xếp trên *Upper East Side South* (`1.76M` chuyến, `$36.48 triệu`) và *Midtown Center* (`1.73M` chuyến, `$43.82 triệu`); **LaGuardia Airport** đứng thứ 6 (`1.28M` chuyến, `$85.94 triệu`).
3. **KPI 3 — Top 10 tuyến hành trình Đón → Trả (`kpi3_top10_od_routes.csv`)**: Cặp di chuyển nội khu *Upper East Side South ↔ Upper East Side North* dẫn đầu toàn thành phố (`255,747` và `218,899` chuyến — tổng `474,646` chuyến hai chiều/năm, cự ly chỉ `~1.07 dặm`), phản ánh nhu cầu đi lại chặng cực ngắn mật độ dày tại Manhattan.
4. **KPI 4 — Phương thức thanh toán & Hành vi tiền tip (`kpi4_tip_by_payment_type.csv`)**: Thẻ tín dụng chiếm áp đảo **79.62%** (`29.57M` chuyến) với tỷ lệ tip chuẩn mực **22.33%** trên giá cước; Tiền mặt chiếm **16.66%** (`6.19M` chuyến — để trống tỷ lệ tip do đồng hồ không ghi nhận tiền tip mặt); nhóm *Flex Fare* (`mã 0`) chiếm **2.71%** (tip **15.34%**).
5. **KPI 5 — So sánh Ngày thường vs Cuối tuần (`kpi5_weekday_vs_weekend.csv` — đủ 365 ngày)**: `260` ngày thường đạt trung bình **104,085.52 chuyến/ngày** (`$3.04 triệu`/ngày, thời lượng `16.79 phút`), cao hơn `105` ngày cuối tuần (**95,937.44 chuyến/ngày**, `$2.71 triệu`/ngày, thời lượng nhanh hơn `15.50 phút` nhờ đường thông thoáng).
6. **KPI 6 — Tổng hợp hiệu quả vận hành theo Quận (`kpi6_borough_summary.csv`)**: **Manhattan** chiếm **88.70%** tổng số chuyến (`32.94M` chuyến, `$792.29 triệu`) với cự ly ngắn `2.48 dặm` (TB `$24.05`/chuyến). Ngược lại, **Queens** dù chỉ chiếm **9.60%** số chuyến nhưng mang về tới **\$261.12 triệu (24.3% tổng doanh thu toàn thành phố)** với cự ly trung bình `12.91 dặm` và tổng thu TB `$73.23`/chuyến nhờ hai sân bay lớn.
7. **KPI 7 — Xu hướng mùa vụ 12 tháng (`kpi7_monthly_trend.csv`)**: Cao điểm rơi vào **tháng 5** (`3.43M` chuyến, `$100.83M`) và **tháng 10** (`3.36M` chuyến, `$100.10M`) trùng mùa du lịch xuân – thu tại NYC; chùng xuống vào mùa nghỉ hè **tháng 7–9** (`2.72M–2.82M` chuyến).

### 6.3. Diễn giải Phân cụm K-Means 12 tháng (`outputs/clusters/`)
- Khảo sát $K \in \{2..6\}$ trên `243` vùng đủ mật độ ($\ge 30$ chuyến/năm): **$K = 3$ đạt đỉnh Silhouette Score cao nhất = `0.5634`** (`WSSSE = 622.42`).
- **Ba hình mẫu không gian vận tải tự nhiên của NYC**:
  - **Cụm 0 — Vùng lõi thương mại & giải trí mật độ cực cao (`95` vùng, `33.22 triệu` chuyến = 89.4%)**: Cự ly ngắn (`3.62 dặm`), tốc độ lưu thông chậm nhất do ùn tắc (`11.95 mph`), giá cước TB `$20.58`, tỷ trọng cuối tuần cao nhất (`31.87%`) — tiêu biểu: *Upper East Side, Midtown Center*.
  - **Cụm 2 — Cửa ngõ Sân bay & Hành lang tốc độ cao (`38` vùng, `3.43 triệu` chuyến)**: Cự ly dài nhất (`10.20 dặm`), tốc độ lưu thông cao nhất (`22.52 mph`), giá cước cao nhất (`$49.57`) — tiêu biểu: *JFK Airport, LaGuardia Airport, East Elmhurst*.
  - **Cụm 1 — Vành đai dân cư ngoại vi (`110` vùng, `161.6 nghìn` chuyến)**: Cự ly trung bình (`7.31 dặm`), thời gian di chuyển lâu (`34.84 phút`), phục vụ nhu cầu đi làm ngày thường là chủ đạo (tỷ trọng cuối tuần thấp nhất, chỉ `17.20%`) — tiêu biểu: *Crown Heights North, Forest Hills*.

---

## CHƯƠNG 7. KẾT QUẢ DEMO VÀ HƯỚNG DẪN ĐỌC MINH CHỨNG SPARK UI

Chèn 6 ảnh từ `docs/evidence/` và chú thích rõ các điểm kiểm chứng:
1. `01_spark_master_ui.png`: Minh chứng cụm Spark 4.1.4 hoạt động phân tán với `1 Alive Worker`, cấp phát đúng `4 Cores` và `3.0 GiB RAM` cho ứng dụng `03-Analytics-SparkSQL-KPIs`.
2. `02_spark_app_jobs.png`: Minh chứng 58 Jobs hoàn thành không lỗi, các truy vấn sau khi nạp cache chỉ mất `0.1s – 3s`.
3. `03_spark_app_stages.png`: Minh chứng thực thi song song `11/11 Tasks` đọc trực tiếp `1,532.9 MiB` từ bộ nhớ đệm, dung lượng `Shuffle Write` cực nhỏ (`649 B – 30.5 KiB`) nhờ tiền tổng hợp cục bộ (*partial aggregation*).
4. `04_spark_sql_queries.png`: Toàn cảnh 17 truy vấn DataFrame/SQL từ bước đếm nạp cache (`31s` quét đĩa lần đầu) đến 7 KPI tiếp theo (`2s – 12s`).
5. `05_spark_sql_broadcast_dag.png`: **Minh chứng quan trọng nhất của thiết kế** — chỉ rõ trên sơ đồ DAG: `Scan parquet (0 ms)` → `InMemoryTableScan (37,135,667 rows)` nối với nhánh phải `Scan csv (263 rows, 12.0 KiB)` → `BroadcastExchange (5 ms)` đi vào `BroadcastHashJoin` và `HashAggregate (spill size: 0.0 B — không tràn bộ nhớ ra đĩa)`.
6. `06_spark_storage_cache.png`: Minh chứng bảng `trips` được lưu `100%` trong RAM (`1,532.9 MiB`, `11 Cached Partitions`), hiển thị rõ `PartitionFilters` và `ReadSchema` chỉ gồm 12 cột.

---

## CHƯƠNG 8. THẢO LUẬN (ĐIỂM MẠNH, HẠN CHẾ & BÀI HỌC KỸ THUẬT)

- **Điểm mạnh**: Kiến trúc tinh gọn đúng trọng tâm `Processing → Analytics`, tự động hóa 1 lệnh, giải quyết trọn vẹn dữ liệu thực 38.3 triệu dòng trên máy 16 GB RAM, kết hợp được cả phân tích mô tả (SQL) và khai phá học máy (MLlib).
- **Hạn chế**: Cụm chạy trên 1 máy vật lý qua Docker WSL2 nên chia sẻ băng thông ổ cứng với hệ điều hành chủ; chưa mở rộng ra nhiều máy vật lý độc lập (multi-host) hoặc kết nối trực tiếp công cụ BI.
- **4 Bài học kỹ thuật rút ra từ thực nghiệm**:
  1. *Schema Drift trên dữ liệu công khai*: Không thể giả định các tệp Parquet cùng năm của cùng một tổ chức có kiểu vật lý giống hệt nhau (sự thay đổi từ tháng 02/2023 của NYC TLC).
  2. *Nhiễu biên thời gian làm sai lệch KPI*: Nếu chỉ lọc theo năm mà không khóa theo tập tháng đầu vào, vài chục bản ghi rò rỉ sang ngày đầu tháng kế tiếp sẽ cộng thêm 1 ngày rỗng vào mẫu số và làm đảo chiều kết luận *Weekday vs Weekend*.
  3. *Chi phí bộ nhớ ẩn của phép Join trong Pandas*: Dung lượng tệp Parquet trên đĩa (845 MB) nhỏ hơn tới ~16 lần so với đỉnh bộ nhớ khi giải nén và `merge` trong Pandas (14.12 GB).
  4. *Tiền xử lý đặc trưng cho K-Means*: Nếu không lấy `log10(trip_count)` và chuẩn hóa Z-score, biến số lượng chuyến (chênh lệch hàng chục nghìn lần) sẽ chi phối hoàn toàn khoảng cách Euclid.

---

## CHƯƠNG 9. KẾT LUẬN & TÀI LIỆU THAM KHẢO

- **Kết luận**: Hệ thống hoàn thành 100% mục tiêu quy trình `Processing → Analytics`, kiểm chứng khớp số liệu tuyệt đối với Pandas và chứng minh thuyết phục lợi thế tốc độ (`2.8x`) cũng như hiệu quả bộ nhớ (`4.6x` ít RAM hơn) của Spark ở quy mô hàng chục triệu bản ghi. Đầu ra CSV chuẩn sẵn sàng tích hợp trực tiếp với nhóm `Analytics → Presentation`.
- **Tài liệu tham khảo gợi ý**:
  1. NYC Taxi and Limousine Commission (2023), *TLC Trip Record Data & Data Dictionary – Yellow Taxi Trip Records*, https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page
  2. Apache Software Foundation (2025), *Apache Spark 4.1.4 Documentation — Spark SQL, DataFrames and MLlib Guide*, https://spark.apache.org/docs/latest/
  3. Zaharia, M. et al. (2016), *Apache Spark: A Unified Engine for Big Data Processing*, Communications of the ACM, 59(11), 56–65.
  4. Rousseeuw, P. J. (1987), *Silhouettes: A graphical aid to the interpretation and validation of cluster analysis*, Journal of Computational and Applied Mathematics, 20, 53–65.

---

## PHỤ LỤC

### Phụ lục A — Bảng phân công nhiệm vụ mẫu (Nhóm 5 thành viên)
*(Mỗi thành viên nắm sâu 1 mảng độc lập để tự tin trả lời vấn đáp trực tiếp phần mình phụ trách)*

| STT | Thành viên | Vai trò chính | Tệp mã nguồn & Chương báo cáo phụ trách | Tỷ lệ đóng góp |
|---:|---|---|---|:---:|
| 1 | `[Họ tên TV 1]` | Hạ tầng cụm Docker Spark & Đóng gói tái lập | `Dockerfile`, `docker-compose.yml`, `00_check_cluster.py`, `run_pipeline.*`, `README.md`; **Chương 1, 4 (kiến trúc & ma trận quyết định), 5** | 20% |
| 2 | `[Họ tên TV 2]` | Thu thập dữ liệu, Xử lý Schema Drift & Input Contract | `01_download_data.py`, `02_prepare_input.py`, `input_quality_summary.csv`; **Chương 3 (3 chữ V, Veracity, Schema Drift)** | 20% |
| 3 | `[Họ tên TV 3]` | Phân tích 7 KPI bằng Spark SQL & Tối ưu Broadcast/Cache | `03_analytics_kpis.py`, `outputs/kpis/*.csv`; **Chương 2 (Spark SQL), Chương 6.2 (diễn giải 7 KPI)** | 20% |
| 4 | `[Họ tên TV 4]` | Khai phá phân cụm K-Means (PySpark MLlib) | `04_analytics_clustering.py`, `outputs/clusters/*.csv`; **Chương 2 (MLlib), Chương 6.3 (phân tích cụm & Silhouette)** | 20% |
| 5 | `[Họ tên TV 5]` | Thực nghiệm mở rộng Spark vs Pandas & Minh chứng Spark UI | `05_benchmark.py`, `spark_vs_pandas_scaling.csv`, `docs/evidence/*.png`; **Chương 6.1, 7, 8, 9 & Tổng hợp PDF** | 20% |

### Phụ lục B — Khai báo sử dụng công cụ AI (Tuân thủ Mục 8 Đề bài)
- **Công cụ sử dụng**: Trợ lý AI lập trình (Google Antigravity / LLM).
- **Mục đích sử dụng**: Hỗ trợ rà soát yêu cầu đề bài, gợi ý tái cấu trúc mã nguồn theo hướng tinh gọn đúng phạm vi `Processing → Analytics`, hỗ trợ tra cứu cú pháp Win32 API đo bộ nhớ tiến trình và rà soát lỗi tương thích lược đồ Parquet giữa các tháng.
- **Phần do nhóm kiểm tra, thực nghiệm và chịu trách nhiệm**: Toàn bộ quyết định lựa chọn phạm vi, quy tắc lọc nghiệp vụ NYC TLC, chạy thực nghiệm thực tế trên 38.31 triệu dòng dữ liệu năm 2023, đối chiếu khớp số liệu giữa Spark và Pandas, chụp và phân tích sơ đồ thực thi Spark UI đều được nhóm trực tiếp kiểm chứng và hiểu rõ cơ chế hoạt động.
