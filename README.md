# Yellow Taxi NYC với HDFS và Spark

Pipeline theo tháng cho đồ án Nhập môn Dữ liệu lớn.

```text
data/raw/ → HDFS thô → Spark làm sạch → HDFS sạch → Spark SQL → 5 CSV + report.json
```

## Chạy một tháng

Mở Docker Desktop. Trong PowerShell tại thư mục repo, kiểm tra `docker compose version` và `python --version`. Dùng Python 3.9 trở lên. Nếu Windows chưa tìm thấy Docker Desktop cài theo người dùng, thêm đường dẫn này cho terminal hiện tại.

```powershell
$env:Path = "$env:LOCALAPPDATA\Programs\DockerDesktop\resources\bin;$env:Path"
```

Repo có sẵn tháng `2023-01` và bảng tên vùng. Khi thiếu tệp, tải về `data/raw/` từ [NYC TLC Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page). Tên tệp có dạng `yellow_tripdata_2023-MM.parquet` và `taxi_zone_lookup.csv`.

```powershell
python run.py pipeline --month 2023-01
```

Git Bash dùng `bash run_pipeline.sh --month 2023-01`. Tháng mặc định là `2023-01`. Để chạy nhiều tháng đã tải, truyền thêm `--month 2023-02` và các tháng cần xử lý.

## Kết quả ở đâu?

| Vị trí | Nội dung |
|---|---|
| HDFS `/user/tlc/raw/` | Tệp Parquet thô được dùng lại giữa các lượt. |
| HDFS `/user/tlc/reference/taxi_zone_lookup.csv` | Bảng tra mã vùng. |
| HDFS `/user/tlc/cleaned/<tháng>/<run_id>/` | Một bộ Parquet sạch cho lượt chạy. G2 đọc lại để kiểm chứng trước khi G3 bắt đầu. |
| `outputs/<tháng>/<run_id>/` | Năm CSV và một `report.json`. Terminal in đường dẫn chính xác khi cả lượt thành công. |

`report.json` chứa số dòng trước/sau, số lỗi trên dữ liệu thô, số dòng bị loại lần đầu theo từng quy tắc, đường dẫn HDFS, dung lượng, thời gian từng bước, cùng số dòng và schema của từng CSV. Xem [hướng dẫn điền báo cáo](docs/sync_notes.md).

Để so tốc độ giữa hai lượt, dùng cùng tháng và xem `seconds` trong từng báo cáo. So riêng `cluster_startup`, `g1_ingest`, `spark_session`, `g2_clean` và `g3_kpis`. Lượt đã có tệp trên HDFS chỉ xác minh kích thước đầu vào; lượt nạp lần đầu còn tính thời gian chép tệp.

Nếu lỗi giữa chừng, thư mục `.pending-…` là lượt chưa hoàn tất. Kết quả của lượt thành công trước vẫn nằm trong thư mục riêng. Các bản cũ trong `data/cleaned/` và `data/phase3_output/` thuộc cấu trúc trước đây.

| CSV | Cách tính |
|---|---|
| `revenue_by_hour.csv` | Tổng `total_amount` theo giờ đón. |
| `top10_zones.csv` | Mười mã vùng có nhiều chuyến đón nhất. Mã vùng tăng dần xử lý đồng hạng. |
| `tip_rate_by_payment.csv` | Tổng tip ghi nhận chia tổng cước cùng tập chuyến. Nhóm tiền mặt và thiếu mã thanh toán để trống tỷ lệ. |
| `weekday_weekend.csv` | Số chuyến và tổng tiền trung bình mỗi ngày có chuyến, chia ngày thường và cuối tuần. |
| `avg_distance_by_zone.csv` | Quãng đường trung bình theo mã vùng đón. |

Hai KPI vùng dùng chuyến có mã khớp bảng tra cứu. Các KPI giữ `RatecodeID = 99` và mã biểu giá null. [Từ điển dữ liệu TLC](https://www.nyc.gov/assets/tlc/downloads/pdf/data_dictionary_trip_records_yellow.pdf)

## Benchmark Pandas–Spark

```powershell
uv run --with pandas --with pyarrow run.py benchmark --month 2023-01 --repeats 3
```

`uv run` tự chuẩn bị môi trường cô lập với Pandas và PyArrow cho lệnh benchmark. Hai công cụ đọc cùng cột `trip_distance` từ cùng tệp Parquet, đếm dòng và tính tổng quãng đường. Mỗi công cụ chạy làm nóng một lượt. Báo cáo ghi từng thời gian đo, trung vị và kiểm tra kết quả khớp. Pandas chạy trên Windows, Spark chạy trong Docker và đọc bản gắn từ cùng thư mục máy. Ghi rõ điều kiện này khi so sánh. Thời gian khởi động cụm và tạo phiên Spark có trường riêng. Kết quả ở `outputs/benchmarks/`.

## Đọc code và chẩn đoán

- Mở `run.py` trước. Hàm `run_pipeline()` khởi động cụm, nạp dữ liệu rồi gọi `src/pipeline.py`.
- `src/pipeline.py` dùng một phiên Spark cho cả `clean.py` và `analyze.py`. `verify.py` chỉ chứa logic đọc lại Parquet để kiểm chứng.
- `python run.py test --month 2023-01` in schema, mẫu và số dòng Parquet thô đã nạp lên HDFS.
- Khi cụm khởi động lỗi, dùng `docker compose ps` và `docker compose logs --tail 50 namenode datanode`. Giao diện cục bộ gồm [HDFS](http://localhost:9870), [Spark Master](http://localhost:8080) và [Spark UI](http://localhost:4040) khi ứng dụng đang chạy.
- Khi cần dừng Docker, dùng `docker compose down`. Volume HDFS được giữ lại.
