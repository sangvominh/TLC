# Đồng bộ Chương 1 và Chương 3 với pipeline

Các câu bên dưới là đề xuất sửa cho bản nháp. Điền số liệu thực nghiệm sau khi bạn chạy pipeline. Các số liệu của lượt chạy mới, benchmark và thử nghiệm nhiều tệp hiện **CHƯA ĐO**.

## Câu và bảng cần cập nhật

| Vị trí | Trích bản nháp | Câu thay thế đề xuất |
|---|---|---|
| 1.1, 3.2 | “mỗi tháng Yellow Taxi có khoảng 2–3 triệu dòng và cả năm khoảng 30–40 triệu dòng” | “Tệp Yellow Taxi tháng 01/2023 nhóm dùng có [`input_rows`] dòng và [`parquet.input_bytes`] byte.” Chỉ ghi số liệu cả năm sau khi chạy cả năm. |
| 1.2, câu hỏi 2 | “Mười vùng nào đón nhiều khách nhất?” | “Mười vùng nào có nhiều chuyến đón nhất, tính theo mã vùng đón?” |
| 1.2, câu hỏi 3 | “Tỷ lệ tip khác nhau ra sao giữa các phương thức thanh toán?” | “Tỷ lệ tip ghi nhận trên cước thay đổi thế nào theo phương thức thanh toán? Tiền mặt và phương thức thiếu mã được để trống vì không xác định được tip từ dữ liệu.” |
| 1.2, câu hỏi 4 | “Ngày thường và cuối tuần khác nhau như thế nào về hoạt động và doanh thu?” | “Số chuyến trung bình mỗi ngày và tổng tiền tính cho khách trung bình mỗi ngày khác nhau thế nào giữa ngày thường và cuối tuần, tính trên các ngày có chuyến?” |
| 1.3 M2, 3.1, 3.4, 3.5 FR2 | “`taxi_zone_lookup.csv` cũng được đưa lên HDFS” và chỗ trống đường dẫn | “`scripts/ingest.py` nạp Parquet vào `/user/tlc/raw/` và lookup vào `/user/tlc/reference/taxi_zone_lookup.csv` trên HDFS. Script xác minh theo kích thước của tệp nguồn.” |
| 1.3 M3, 1.4, 3.2, 3.4 | “`data/cleaned/` dạng Parquet phân mảnh” | “G2 ghi một bản Parquet sạch trên HDFS tại `/user/tlc/cleaned/<tháng>/<run_id>/`. Tạo thư mục phân vùng `pickup_month=…` khi dữ liệu sạch có nhiều tháng đón.” |
| 1.3 M4, 3.4 | “Sinh ra 5 tệp CSV, mỗi tệp ứng với một KPI” | “G3 ghi năm tệp có header gồm `revenue_by_hour.csv`, `top10_zones.csv`, `tip_rate_by_payment.csv`, `weekday_weekend.csv` và `avg_distance_by_zone.csv` tại `outputs/<tháng>/<run_id>/`.” |
| 1.4 | “viết script benchmark bằng Pandas và Spark” | “Nhóm có lệnh benchmark Pandas–Spark để đọc cùng một cột Parquet, đếm dòng và cộng quãng đường.” Chuyển sang mô tả kết quả sau khi đo. |
| 3.1, Bảng 3.0 | “`[ĐIỀN: script/lệnh tải, ví dụ download_data.sh]`” | Ghi lệnh tải thực tế và ngày tải. README có lệnh `curl.exe` cho hai tệp. URL trang công bố là [TLC Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page). |
| 3.2, Bảng 3.1 | `PULocationID`, `DOLocationID` và `payment_type` ghi `int` | Ba cột có kiểu vật lý Parquet `INT64`; điền `long` khi `printSchema()` xác nhận. Với hai cột thời gian, điền đúng kiểu Spark in ra. `passenger_count` và `RatecodeID` được cast từ `double` sang `int`. |
| 3.2, Bảng 3.1 | `fare_amount` dùng ở KPI 1, 3, 4 và `total_amount` còn chờ điền | “`fare_amount` dùng để lọc ở G2 và làm mẫu số KPI 3. `total_amount` dùng cho KPI 1 và 4. `tip_amount` dùng làm tử số KPI 3.” |
| 3.3, Bảng lỗi | “Nhóm đo lường các lỗi sau trên dữ liệu thực” | “Các nhóm lỗi được đếm độc lập trên dữ liệu thô nên một chuyến có thể xuất hiện trong nhiều nhóm. Tỷ lệ mỗi nhóm lấy số dòng của nhóm chia cho tổng dòng thô. Tốc độ chỉ được đánh giá khi thời lượng và quãng đường dương, có giá trị tính được.” |
| 3.4, hợp đồng dữ liệu | “Dữ liệu sạch là đầu vào duy nhất của Phase 3” | “G3 lấy bản ghi chuyến từ Parquet sạch trên HDFS và dùng CSV lookup trên HDFS để ánh xạ vùng. Hai KPI theo vùng dùng mã đón `LocationID` và chỉ lấy các chuyến khớp lookup.” |
| 3.4, hợp đồng dữ liệu | “`RatecodeID = 99` được giữ lại ở Phase 2 và xử lý tùy từng KPI” | “G2 giữ mã 99. Cả năm KPI giữ chuyến có mã 99 hoặc mã null vì các phép tính không cần phân loại biểu giá.” |
| 1.3 M6, 3.5 FR6 và NFR3 | “Chạy lần lượt Giai đoạn 1–3 bằng `run_pipeline.sh`” | “`bash run_pipeline.sh` khởi động cụm, chờ sẵn sàng, chạy G1 → G2 → G3 và dừng khi lỗi. PowerShell dùng `python run.py pipeline`.” |

Nguồn để giải thích số tiền, tip tiền mặt và mã biểu giá 99. [Từ điển dữ liệu Yellow Taxi](https://www.nyc.gov/assets/tlc/downloads/pdf/data_dictionary_trip_records_yellow.pdf)

## Điền số liệu sau khi chạy

Chạy theo [README](../README.md) và lưu log terminal. `outputs/<tháng>/<run_id>/report.json` được công bố khi cả pipeline thành công. Các trường G2 nằm dưới `cleaning`.

| Cần điền | Lấy từ đâu |
|---|---|
| Số dòng thô, sạch và tổng số dòng loại | `cleaning.input_rows`, `cleaning.output_rows`, `cleaning.rows_removed_total`. |
| Bảng 3.3 · số dòng và tỷ lệ lỗi thô | `raw_quality` gồm `invalid_time`, `invalid_distance`, `speed_over_limit`, `invalid_fare`, `passenger_zero_or_over_six`, `missing_location`. Mẫu số là `input_rows`. |
| Bảng 4.2/5.2 · tác động từng quy tắc | `rules[]` có `rule`, `rows_in`, `rows_out`, `rows_removed`. Dùng `transformations.passenger_count` cho số dòng chuyển null. Dùng `validation` cho xác minh đọc lại HDFS. |
| Dung lượng Parquet | `parquet.input_bytes` và `parquet.cleaned_hdfs_bytes`. |
| Thời gian từng giai đoạn | `seconds.cluster_startup`, `seconds.spark_session`, `seconds.g1_ingest`, `seconds.g2_clean` và `seconds.g3_kpis`. Dùng tệp benchmark riêng cho so sánh Pandas–Spark. |
| Schema, số dòng và tệp CSV từng KPI | `kpis.<tên>.schema`, `kpis.<tên>.rows`, `kpis.<tên>.path` trong báo cáo của lượt chạy. Kiểu dữ liệu lấy từ Spark trước khi ghi CSV. |
| Bảng 3.1 · schema thô và sạch | `cleaning.input_schema` và `cleaning.validation.schema`. `python run.py test` in thêm mẫu của tệp thô tháng 01. |

```powershell
docker compose exec -T namenode hdfs dfs -ls /user/tlc/raw
docker compose exec -T namenode hdfs dfs -ls /user/tlc/reference
docker compose exec -T namenode hdfs dfs -du -s /user/tlc/cleaned
Get-ChildItem outputs/2023-01 -Directory
# Mở report.json trong đúng thư mục lượt chạy mà terminal đã in.
```

## Bảng 2.1 và 5.1

Compose khai báo Hadoop **3.5.0**, Spark **4.1.4**, Scala **2.13**, Java **17** theo tag image. Spark Master có giới hạn **0,5 CPU, 2 GiB**. Worker có giới hạn **3 CPU, 4 GiB** và quảng bá **3 core, 3 GiB** cho Spark. NameNode và DataNode mỗi dịch vụ có giới hạn **1 CPU, 1 GiB**, với Java heap tối đa **512 MiB**. Đây là cấu hình Compose, còn phiên bản chạy thực tế và thông số máy dùng các lệnh sau.

```powershell
docker --version
docker compose version
python --version
docker compose exec -T namenode hdfs version
docker compose exec -T spark-master /opt/spark/bin/spark-submit --version
docker compose exec -T spark-master python3 --version
Get-CimInstance Win32_Processor | Select-Object Name,NumberOfCores,NumberOfLogicalProcessors
Get-CimInstance Win32_ComputerSystem | Select-Object TotalPhysicalMemory
```

## Minh chứng còn thiếu

- Lượt benchmark Pandas–Spark thực tế và đối chiếu KPI bằng Pandas. Benchmark đã có lệnh chạy, còn đối chiếu từng KPI bằng Pandas cần thực nghiệm riêng nếu giữ NFR1.
- Thử nghiệm mở rộng nhiều tệp, đo RAM và thông lượng, số task/partition từ Spark UI. Chỉ đánh dấu đạt khi bạn có log hoặc ảnh chụp.
- Ngày tải dữ liệu và minh chứng chạy G1–G3 trên máy bạn. Các Parquet và CSV có sẵn trong Git thuộc lượt trước.
