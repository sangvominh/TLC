"""Phase 4: doc cung file/cot, dem chuyen va cong tien theo gio, do 3 lan."""
import argparse
import csv
import json
import math
from pathlib import Path
import statistics
import time

# Hai bên đọc cùng file thô một tháng, cùng hai cột; không dùng đầu ra cleaned.
INPUT = "/data/raw/yellow_tripdata_2023-01.parquet"
COLUMNS = ["tpep_pickup_datetime", "total_amount"]


def pandas_job():
    import pandas as pd
    # Pandas đọc dữ liệu ngay, sau đó tách giờ đón để gom nhóm.
    frame = pd.read_parquet(INPUT, columns=COLUMNS, engine="pyarrow")
    frame["pickup_hour"] = frame.tpep_pickup_datetime.dt.hour
    # size đếm số chuyến, kể cả khi total_amount thiếu; dropna=False giữ nhóm giờ null.
    grouped = frame.groupby("pickup_hour", dropna=False).agg(
        trip_count=("total_amount", "size"), revenue=("total_amount", "sum"))
    return [{"hour": None if pd.isna(hour) else int(hour), "trip_count": int(row.trip_count),
             "revenue": float(row.revenue)} for hour, row in grouped.iterrows()]


def spark_job(spark):
    from pyspark.sql import functions as F
    # file:/// chỉ rõ file trong volume Docker; thiếu tiền tố có thể bị hiểu là HDFS.
    frame = spark.read.parquet("file://" + INPUT).select(*COLUMNS)
    grouped = frame.groupBy(F.hour("tpep_pickup_datetime").alias("hour")).agg(
        F.count("*").alias("trip_count"), F.sum("total_amount").alias("revenue"))
    # Spark thực thi khi có action: collect() buộc đọc + tính xong trước khi dừng đồng hồ.
    # Chỉ lấy các nhóm giờ đã tổng hợp về driver, không lấy toàn bộ chuyến đi về Python.
    return [row.asDict() for row in grouped.orderBy("hour").collect()], frame


def check_equal(left, right):
    # Ghép theo giờ để so sánh đúng nhóm, không phụ thuộc thứ tự kết quả trả về.
    left = {r["hour"]: r for r in left}
    right = {r["hour"]: r for r in right}
    if left.keys() != right.keys():
        raise ValueError("Pickup-hour groups differ")
    for hour in left:
        # Số chuyến phải bằng nhau; tổng tiền cho phép lệch 1 cent do cộng số thực.
        if (left[hour]["trip_count"] != right[hour]["trip_count"]
                or not math.isclose(left[hour]["revenue"], right[hour]["revenue"], rel_tol=0, abs_tol=0.01)):
            raise ValueError(f"Results differ at hour {hour}")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--engine", choices=["pandas", "spark"], required=True)
    parser.add_argument("--output", required=True)
    parser.add_argument("--ui-wait", type=int, default=90)
    args = parser.parse_args()
    output = Path(args.output)
    output.mkdir(parents=True, exist_ok=True)
    spark = None
    startup = 0.0
    if args.engine == "pandas":
        # Import thư viện trước khi đo; giới hạn luồng Arrow theo worker 3 CPU.
        import pandas as pd
        import pyarrow as pa
        pa.set_cpu_count(3)
        pa.set_io_thread_count(3)
        versions = {"pandas": pd.__version__, "pyarrow": pa.__version__}
    else:
        from pyspark.sql import SparkSession
        # Thời gian tạo SparkSession đo riêng, không cộng vào ba lần đọc + xử lý.
        started = time.perf_counter()
        # shuffle.partitions=4 dành cho bước gom nhóm; partition đọc file được ghi riêng bên dưới.
        spark = (SparkSession.builder.appName("TLC-Phase4-Benchmark")
                 .config("spark.sql.session.timeZone", "UTC")
                 .config("spark.sql.shuffle.partitions", "4").getOrCreate())
        startup = time.perf_counter() - started
        spark.sparkContext.setLogLevel("WARN")
        versions = {"spark": spark.version}
    try:
        measurements = []
        reference = None
        # Đo ba lần trên một phiên; không gọi cache()/persist() cho DataFrame.
        for trial in range(1, 4):
            if spark:
                # Đặt nhãn trial-1/2/3 để dễ tìm từng lần đo trên Spark UI.
                spark.sparkContext.setJobGroup(f"trial-{trial}", f"Phase 4 - read + revenue by hour - trial {trial}")
            # Phạm vi đo: đọc hai cột -> tách giờ -> đếm/cộng tiền -> nhận kết quả.
            started = time.perf_counter()
            if args.engine == "pandas":
                result = pandas_job()
            else:
                result, frame = spark_job(spark)
            elapsed = time.perf_counter() - started
            # Kiểm tra các lần đo của cùng công cụ phải cho kết quả khớp nhau.
            if reference is not None:
                check_equal(reference, result)
            reference = result
            measurements.append({"engine": args.engine, "trial": trial,
                                 "seconds": round(elapsed, 6),
                                 "rows": sum(row["trip_count"] for row in result)})
            print(json.dumps(measurements[-1]), flush=True)
        report = {"engine": args.engine, "input": INPUT, "input_bytes": Path(INPUT).stat().st_size,
                  "columns": COLUMNS, "versions": versions, "measurements": measurements,
                  "result": reference, "spark_startup_seconds": round(startup, 6)}
        if spark:
            # Ghi số partition quét file, mã ứng dụng và địa chỉ UI làm minh chứng.
            report["input_partitions"] = frame.rdd.getNumPartitions()
            report["application_id"] = spark.sparkContext.applicationId
            report["ui"] = spark.sparkContext.uiWebUrl
            # run.py đã chạy Pandas trước và lưu kết quả trong cùng volume /data.
            pandas = json.loads((output / "pandas.json").read_text(encoding="utf-8"))
            if pandas["input_bytes"] != report["input_bytes"] or pandas["columns"] != COLUMNS:
                raise ValueError("Pandas and Spark did not read the same input")
            # Đối chiếu hai công cụ trước khi công bố bảng so sánh thời gian.
            check_equal(pandas["result"], reference)
            report["results_match"] = True
            # benchmark.csv: 6 lần đo; summary.csv: 2 dòng gồm ba lần và trung bình mỗi bên.
            with (output / "benchmark.csv").open("w", newline="", encoding="utf-8") as handle:
                writer = csv.DictWriter(handle, fieldnames=["engine", "trial", "seconds", "rows"])
                writer.writeheader()
                writer.writerows(pandas["measurements"] + measurements)
            with (output / "summary.csv").open("w", newline="", encoding="utf-8") as handle:
                writer = csv.writer(handle)
                writer.writerow(["engine", "trial_1_s", "trial_2_s", "trial_3_s", "mean_s", "rows", "results_match"])
                for data in (pandas, report):
                    values = [row["seconds"] for row in data["measurements"]]
                    writer.writerow([data["engine"], *values, round(statistics.mean(values), 6),
                                     data["measurements"][0]["rows"], True])
        # JSON giữ phiên bản thư viện, số đo và kết quả để có thể đối chiếu lại.
        (output / f"{args.engine}.json").write_text(json.dumps(report, indent=2), encoding="utf-8")
        if spark:
            print(f"RESULTS MATCH. Spark UI: http://localhost:4040 (scan partitions: {report['input_partitions']})", flush=True)
            print(f"UI open for up to {args.ui_wait} seconds; waiting is excluded from benchmark times.", flush=True)
            # Giữ phiên Spark còn sống để chụp cổng 4040; phần chờ nằm ngoài thời gian đo.
            # STOP_UI cho phép kết thúc chờ sớm khi đã chụp xong.
            (output / "UI_READY").touch()
            deadline = time.monotonic() + max(0, args.ui_wait)
            while time.monotonic() < deadline and not (output / "STOP_UI").exists():
                time.sleep(1)
    finally:
        if spark:
            # Luôn giải phóng Spark, kể cả khi đối chiếu kết quả bị lỗi.
            spark.stop()


if __name__ == "__main__":
    main()
