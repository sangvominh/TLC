"""
Bước 02: Chuẩn bị đầu vào chuẩn (Input Data Contract) cho giai đoạn Processing -> Analytics.

Vai trò:
  - Đọc các tệp Parquet thô theo tháng từ /workspace/data/raw/
  - Áp dụng 6 quy tắc lọc dữ liệu bẩn thực tế của NYC TLC (thời gian, biên tháng, quãng đường, tốc độ, tài chính, mã vùng)
  - Chuẩn hóa kiểu dữ liệu & trích xuất các cột đặc trưng phục vụ phân tích (pickup_date, pickup_hour, pickup_month, is_weekend, speed_mph)
  - Ghi ra Parquet phân vùng theo pickup_month tại /workspace/data/processed/yellow_2023/
  - Xuất bảng thống kê chất lượng đầu vào tại /workspace/outputs/input_quality_summary.csv

Cách chạy:
  docker compose exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /workspace/scripts/02_prepare_input.py --months 1
"""

import argparse
import csv
from functools import reduce
import time
from pathlib import Path
from pyspark.sql import DataFrame, SparkSession, functions as F


RAW_DIR = Path("/workspace/data/raw")
PROCESSED_DIR = Path("/workspace/data/processed/yellow_2023")
SUMMARY_CSV = Path("/workspace/outputs/input_quality_summary.csv")

MAX_DURATION_MIN = 360.0   # Tối đa 6 giờ (loại chuyến quên tắt đồng hồ)
MAX_DISTANCE_MILES = 100.0 # Tối đa 100 dặm
MAX_SPEED_MPH = 80.0       # Tối đa 80 dặm/giờ trong đô thị NYC


def parse_months(tokens: list[str]) -> list[int]:
    """Đọc danh sách tháng dạng '1', '1 2 3' hoặc khoảng '1-3', '1-12'."""
    months = set()
    for token in tokens:
        for part in token.split(","):
            part = part.strip()
            if not part:
                continue
            if "-" in part:
                start_s, end_s = part.split("-", 1)
                start, end = int(start_s), int(end_s)
                if not (1 <= start <= end <= 12):
                    raise ValueError(f"Khoảng tháng không hợp lệ: {part}")
                months.update(range(start, end + 1))
            else:
                m = int(part)
                if not (1 <= m <= 12):
                    raise ValueError(f"Tháng không hợp lệ: {m}")
                months.add(m)
    return sorted(months)


def build_clean_dataframe(raw_df, target_months: list[int]):
    """Áp dụng 6 quy tắc làm sạch và chuẩn hóa schema đầu vào cho Analytics."""
    pickup = F.col("tpep_pickup_datetime")
    dropoff = F.col("tpep_dropoff_datetime")
    passenger = F.col("passenger_count")

    # Thời lượng tính chính xác đến micro-giây rồi đổi sang phút
    duration_min = (
        F.unix_micros(dropoff.cast("timestamp")) - F.unix_micros(pickup.cast("timestamp"))
    ) / 60_000_000.0
    speed_mph = F.try_divide(F.col("trip_distance") * 60.0, duration_min)

    # Gộp toàn bộ 6 quy tắc vào 1 phép .filter() duy nhất để Spark đẩy điều kiện xuống tầng đọc Parquet
    valid_condition = (
        # 1. Thời gian hợp lệ: trả khách sau đón khách, thời lượng (0, 360] phút
        (dropoff > pickup)
        & (duration_min > 0)
        & (duration_min <= MAX_DURATION_MIN)
        # 2. Đúng năm 2023 VÀ đúng danh sách tháng đầu vào (chặn rò rỉ ngày sang tháng kế tiếp)
        & (pickup >= F.lit("2023-01-01").cast("timestamp"))
        & (pickup < F.lit("2024-01-01").cast("timestamp"))
        & F.month(pickup).isin(target_months)
        # 3. Quãng đường hợp lệ: (0, 100] dặm
        & (F.col("trip_distance") > 0)
        & (F.col("trip_distance") <= MAX_DISTANCE_MILES)
        & ~F.isnan("trip_distance")
        # 4. Tốc độ trung bình hợp lệ: <= 80 mph
        & (speed_mph <= MAX_SPEED_MPH)
        # 5. Tài chính hợp lệ: cước > 0, tổng tiền > 0, tiền tip >= 0 (loại hoàn tiền/âm/NaN)
        & (F.col("fare_amount") > 0) & ~F.isnan("fare_amount")
        & (F.col("total_amount") > 0) & ~F.isnan("total_amount")
        & (F.col("tip_amount") >= 0) & ~F.isnan("tip_amount")
        # 6. Đầy đủ mã vùng đón và trả khách để Join bảng Zone
        & F.col("PULocationID").isNotNull()
        & F.col("DOLocationID").isNotNull()
    )

    return (
        raw_df.filter(valid_condition)
        .select(
            F.col("VendorID").cast("int").alias("VendorID"),
            pickup.alias("tpep_pickup_datetime"),
            dropoff.alias("tpep_dropoff_datetime"),
            # Soft-imputation: giữ lại chuyến có số khách = 0 hoặc > 6 (đặt thành NULL) để bảo toàn doanh thu
            F.when((passenger <= 0) | (passenger > 6), F.lit(None))
            .otherwise(passenger)
            .cast("int")
            .alias("passenger_count"),
            F.col("RatecodeID").cast("int").alias("RatecodeID"),
            F.col("payment_type").cast("int").alias("payment_type"),
            F.col("PULocationID").cast("int").alias("PULocationID"),
            F.col("DOLocationID").cast("int").alias("DOLocationID"),
            F.col("trip_distance").cast("double").alias("trip_distance"),
            F.round(duration_min, 2).alias("trip_duration_min"),
            F.round(speed_mph, 2).alias("speed_mph"),
            F.col("fare_amount").cast("double").alias("fare_amount"),
            F.col("tip_amount").cast("double").alias("tip_amount"),
            F.col("tolls_amount").cast("double").alias("tolls_amount"),
            F.col("congestion_surcharge").cast("double").alias("congestion_surcharge"),
            F.col("airport_fee").cast("double").alias("airport_fee"),
            F.col("total_amount").cast("double").alias("total_amount"),
            # Các cột chiều thời gian chuẩn hóa sẵn cho Spark SQL KPIs
            F.to_date(pickup).alias("pickup_date"),
            F.hour(pickup).alias("pickup_hour"),
            F.dayofweek(pickup).isin(1, 7).alias("is_weekend"),  # 1 = Chủ Nhật, 7 = Thứ Bảy
            F.month(pickup).alias("pickup_month"),
        )
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="Chuẩn bị dữ liệu Parquet sạch phân vùng theo tháng.")
    parser.add_argument(
        "--months",
        nargs="+",
        default=["1"],
        help="Các tháng năm 2023 cần chuẩn bị, ví dụ: 1 | 1-3 | 1-12 (mặc định: 1)",
    )
    args = parser.parse_args()
    months = parse_months(args.months)

    input_paths = []
    for m in months:
        p = RAW_DIR / f"yellow_tripdata_2023-{m:02d}.parquet"
        if not p.exists():
            raise FileNotFoundError(
                f"Chưa có tệp {p.name}. Hãy chạy: python scripts/01_download_data.py --months {' '.join(args.months)}"
            )
        input_paths.append(str(p))

    t0 = time.perf_counter()
    spark = (
        SparkSession.builder
        .appName("02-Prepare-Analytics-Input")
        .config("spark.executor.memory", "3g")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "12")
        # Chỉ ghi đè đúng các phân vùng tháng được chạy, giữ nguyên các tháng khác đã xử lý trước đó
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    try:
        print("\n" + "=" * 65)
        print(f"CHUẨN BỊ ĐẦU VÀO ANALYTICS — THÁNG: {months}")
        print("=" * 65)

        # Xử lý Schema Drift thực tế của NYC TLC năm 2023 (tháng 01 dùng int64/double & airport_fee,
        # tháng 02-12 đổi sang int32/int64 & Airport_fee): đọc riêng từng tệp tháng, chuẩn hóa về
        # đúng 21 cột hợp đồng dữ liệu bằng build_clean_dataframe() rồi gộp bằng unionByName.
        raw_dfs = [spark.read.parquet(p) for p in input_paths]
        raw_rows = sum(df.count() for df in raw_dfs)

        clean_dfs = [build_clean_dataframe(df, months) for df in raw_dfs]
        clean_df = reduce(DataFrame.unionByName, clean_dfs)
        PROCESSED_DIR.mkdir(parents=True, exist_ok=True)

        t_write = time.perf_counter()
        clean_df.write.mode("overwrite").partitionBy("pickup_month").parquet(str(PROCESSED_DIR))
        elapsed = time.perf_counter() - t_write

        # Đọc lại chính dữ liệu Parquet vừa ghi để xác nhận số dòng và số ngày thực tế mỗi tháng
        verified_df = spark.read.parquet(str(PROCESSED_DIR)).filter(F.col("pickup_month").isin(months))
        month_stats = (
            verified_df.groupBy("pickup_month")
            .agg(
                F.count("*").alias("clean_rows"),
                F.countDistinct("pickup_date").alias("distinct_days"),
                F.round(F.sum("total_amount"), 2).alias("total_revenue_usd"),
            )
            .orderBy("pickup_month")
            .collect()
        )

        clean_rows = sum(row["clean_rows"] for row in month_stats)
        removed_rows = raw_rows - clean_rows
        removed_pct = (removed_rows / raw_rows * 100.0) if raw_rows else 0.0

        print(f"  - Tổng dòng đọc thô    : {raw_rows:,}")
        print(f"  - Tổng dòng sạch hợp lệ: {clean_rows:,}")
        print(f"  - Số dòng loại bỏ      : {removed_rows:,} ({removed_pct:.2f}%)")
        print(f"  - Thời gian xử lý & ghi: {elapsed:.2f} giây")
        print("-" * 65)
        for row in month_stats:
            print(
                f"  + Tháng {row['pickup_month']:02d}/2023: {row['clean_rows']:,} chuyến | "
                f"{row['distinct_days']} ngày | Doanh thu: ${row['total_revenue_usd']:,.2f}"
            )

        # Lưu bảng tóm tắt ra CSV để đưa vào mục Input của báo cáo
        SUMMARY_CSV.parent.mkdir(parents=True, exist_ok=True)
        with SUMMARY_CSV.open("w", encoding="utf-8", newline="") as f:
            writer = csv.writer(f)
            writer.writerow(["months_processed", "raw_rows", "clean_rows", "removed_rows", "removed_pct", "processing_seconds"])
            writer.writerow([
                ",".join(f"2023-{m:02d}" for m in months),
                raw_rows,
                clean_rows,
                removed_rows,
                round(removed_pct, 4),
                round(elapsed, 2),
            ])

        print(f"\n[OK] Đã lưu Parquet phân vùng tại: {PROCESSED_DIR}")
        print(f"[OK] Đã lưu thống kê đầu vào tại : {SUMMARY_CSV} (tổng thời gian: {time.perf_counter() - t0:.2f}s)")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
