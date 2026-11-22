# Phase 4 — Đo Pandas và Spark

Đã chạy ngày **19/11/2026**, run `20261119-080824`. Phase 2 và Phase 3 giữ bản
nhánh `main`, commit nền `0563b94`; Phase 4 không sửa dữ liệu hoặc chạy lại hai phase này.

## Cách đo

- File tháng: `yellow_tripdata_2023-01.parquet`, **47.673.370 byte**, **3.066.766 dòng**.
- Đọc cùng **hai cột** `tpep_pickup_datetime`, `total_amount`; đếm chuyến và tổng tiền
  theo giờ đón. Phép tổng hợp buộc Spark xử lý dữ liệu thật trước khi dừng đồng hồ.
- Mỗi bên chạy **3 lần**; Pandas chạy trước, Spark chạy sau, không chạy đồng thời.
- Đo từ trước khi đọc đến khi có kết quả tổng hợp. Không tính import thư viện,
  khởi tạo SparkSession, ghi file, chờ chụp ảnh hoặc chép kết quả về máy.
- Khởi tạo SparkSession đo riêng: **9,803 giây**; đây chưa phải toàn bộ thời gian khởi động `spark-submit`.
- Không dùng `cache()`/`persist()` trong benchmark; không xóa cache hệ điều hành giữa các lần đo.

## Kết quả, đơn vị giây

| Công cụ | Lần 1 | Lần 2 | Lần 3 | Trung bình |
|---|---:|---:|---:|---:|
| Pandas | 0,323777 | 0,242470 | 0,189960 | **0,252069** |
| Spark | 10,608897 | 1,896736 | 1,393594 | **4,633076** |

Hai bên đều có **3.066.766 chuyến** và cùng 24 nhóm giờ. Đối chiếu từng giờ:
số chuyến bằng nhau, chênh lệch tổng tiền tối đa cho phép **0,01 USD** vì phép cộng số thực.
Mỗi công cụ cũng kiểm tra kết quả của ba lần chạy khớp nhau.

**Kết luận:** trong phép đo một file nhỏ và hai cột này, Pandas nhanh hơn Spark.
Spark có chi phí lập kế hoạch, tạo tác vụ và điều phối; lần đầu còn có chi phí khởi động
thực thi/JIT. Những lần sau chịu ảnh hưởng của quá trình làm nóng và cache hệ điều hành.
Phép đo này chưa chứng minh Spark nhanh hơn Pandas ở dữ liệu lớn hoặc trong các công việc khác.

## Môi trường và ảnh minh chứng

- Pandas **2.3.3**, PyArrow **23.0.1**, Spark **4.1.4**.
- Pandas chạy trong `spark-worker`, giới hạn **3 CPU, 4 GiB**; Arrow dùng 3 luồng CPU/I/O.
- Spark dùng cùng worker, một executor 3 core/1 GiB; có thêm driver trong
  `spark-master` giới hạn **0,5 CPU, 2 GiB**. Vì có thêm driver, tổng tài nguyên hai
  cách chạy không hoàn toàn bằng nhau; số đo áp dụng cho cấu hình này.
- Nguồn đọc ở volume `/data` dùng chung. Input Spark có **3 partition**;
  các stage quét trong ảnh có **3/3 task** hoàn tất. Các stage tổng hợp có thể có số task khác.
- Ảnh chụp giao diện thật của ứng dụng `TLC-Phase4-Benchmark`,
  ID `app-20261119080834-0001`, tại cổng **4040** khi phiên còn mở.

[Ảnh Jobs — thời gian và công việc](results/phase4/20261119-080824/spark-jobs.png)
· [Ảnh Stages — thời gian và task](results/phase4/20261119-080824/spark-stages.png)

## File bàn giao và chạy lại

- [src/benchmark.py](src/benchmark.py): đọc bằng Pandas/Spark, đo 3 lần, đối chiếu và ghi CSV.
- [run.py](run.py): tác vụ `benchmark` chạy Pandas ở worker, Spark qua `spark-submit`, lấy kết quả về máy.
- [summary.csv](results/phase4/20261119-080824/summary.csv),
  [benchmark.csv](results/phase4/20261119-080824/benchmark.csv).
- [pandas.json](results/phase4/20261119-080824/pandas.json),
  [spark.json](results/phase4/20261119-080824/spark.json),
  [pandas.log](results/phase4/20261119-080824/pandas.log),
  [spark.log](results/phase4/20261119-080824/spark.log).

Khi cụm đã mở và worker đã có thư viện theo [README](README.md):

```powershell
$env:DOCKER_CONTEXT = 'desktop-linux'
python run.py benchmark
```

Lệnh giữ UI 90 giây để người chạy chụp ảnh. Lần kiểm chứng này dùng
`--ui-wait 180` và kết thúc phần chờ sớm sau khi đã chụp đủ ảnh; khoảng chờ không nằm trong bảng đo.
Mỗi lần chạy tạo thư mục mới. Hai ảnh trong báo cáo do Chrome headless chụp từ UI local.

## Lần chạy lại ngày 21/11/2026

Run `20261121-053632` cũng xử lý **3.066.766 dòng**, kết quả hai công cụ khớp nhau.
Thời gian trung bình: Pandas **0,325215 giây**, Spark **4,797483 giây**.
[Bảng số đo](results/phase4/20261121-053632/summary.csv),
[ảnh Jobs](results/phase4/20261121-053632/spark-jobs.png) và
[ảnh Stages](results/phase4/20261121-053632/spark-stages.png).

Đã có bảng so sánh và ảnh minh chứng theo các đầu việc Phase 4 của v2.
Phép đo hiện gồm đọc và tổng hợp; chưa đo thời gian chỉ đọc riêng, chưa chứng minh
lợi thế tốc độ của Spark trên dữ liệu lớn. Chưa triển khai Phase 5.
Có sử dụng AI để hỗ trợ viết và chạy kiểm chứng phần này.
