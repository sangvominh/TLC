"""
Bước 03 (Trọng tâm 1 — Processing -> Analytics): Phân tích 7 KPI nghiệp vụ bằng Spark SQL.

Các kỹ thuật tối ưu Apache Spark áp dụng trực tiếp trong tệp này:
  1. Partition Pruning  : Chỉ quét đúng các thư mục phân vùng pickup_month=... được yêu cầu.
  2. Column Pruning     : Chỉ nạp 12 cột cần thiết từ Parquet thay vì toàn bộ 21 cột.
  3. DataFrame Caching  : .cache() bảng chuyến đi trong RAM Worker để dùng chung cho cả 7 câu SQL.
  4. Broadcast Hash Join: Phát tán bảng taxi_zone_lookup.csv (265 dòng ~ 12 KB) tới mọi Worker,
                          tránh Shuffle hàng triệu dòng chuyến đi qua mạng khi JOIN.

Cách chạy:
  docker compose exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /workspace/scripts/03_analytics_kpis.py --months 1
"""

import argparse
import csv
import time
from pathlib import Path
from pyspark.sql import SparkSession, functions as F


PROCESSED_DIR = Path("/workspace/data/processed/yellow_2023")
ZONE_LOOKUP_CSV = Path("/workspace/data/raw/taxi_zone_lookup.csv")
KPI_OUT_DIR = Path("/workspace/outputs/kpis")

ZONE_SCHEMA = "LocationID INT, Borough STRING, Zone STRING, service_zone STRING"


def parse_months(tokens: list[str]) -> list[int]:
    """Đọc danh sách tháng dạng '1', '1 2 3' hoặc khoảng '1-3', '1-12'."""
    months = set()
    for token in tokens:
        for part in token.split(","):
            part = part.strip()
            if not part:
                continue
            if "-" in part:
                s, e = part.split("-", 1)
                months.update(range(int(s), int(e) + 1))
            else:
                months.add(int(part))
    return sorted(months)


def save_csv(df, out_path: Path) -> int:
    """Thu bảng kết quả KPI (kích thước nhỏ sau gom nhóm) về Driver và ghi CSV gọn, không sinh file rác."""
    out_path.parent.mkdir(parents=True, exist_ok=True)
    rows = df.collect()
    with out_path.open("w", encoding="utf-8", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(df.columns)
        for row in rows:
            writer.writerow(["" if v is None else v for v in row])
    return len(rows)


KPI_SQL = {
    # KPI 1: Biến động nhu cầu, doanh thu và thời gian di chuyển theo 24 khung giờ trong ngày
    "kpi1_hourly_demand_revenue": """
        SELECT
            pickup_hour,
            COUNT(*) AS trip_count,
            ROUND(SUM(total_amount), 2) AS total_revenue,
            ROUND(AVG(fare_amount), 2) AS avg_fare,
            ROUND(AVG(trip_duration_min), 2) AS avg_duration_min
        FROM trips
        GROUP BY pickup_hour
        ORDER BY pickup_hour
    """,

    # KPI 2: Top 10 vùng đón khách lớn nhất (dùng Broadcast Join với bảng vùng, bỏ mã Unknown/N/A)
    "kpi2_top10_pickup_zones": """
        SELECT /*+ BROADCAST(z) */
            z.LocationID,
            z.Borough,
            z.Zone,
            COUNT(*) AS trip_count,
            ROUND(SUM(t.total_amount), 2) AS total_revenue,
            ROUND(AVG(t.fare_amount), 2) AS avg_fare,
            ROUND(AVG(t.trip_distance), 2) AS avg_distance
        FROM trips t
        JOIN zones z ON t.PULocationID = z.LocationID
        WHERE z.Borough NOT IN ('Unknown', 'N/A')
        GROUP BY z.LocationID, z.Borough, z.Zone
        ORDER BY trip_count DESC, z.LocationID ASC
        LIMIT 10
    """,

    # KPI 3: Top 10 tuyến hành trình Đón -> Trả (Origin - Destination) nhộn nhịp nhất
    "kpi3_top10_od_routes": """
        SELECT /*+ BROADCAST(zp, zd) */
            zp.Borough AS pickup_borough,
            zp.Zone AS pickup_zone,
            zd.Borough AS dropoff_borough,
            zd.Zone AS dropoff_zone,
            COUNT(*) AS trip_count,
            ROUND(AVG(t.trip_distance), 2) AS avg_distance,
            ROUND(AVG(t.trip_duration_min), 2) AS avg_duration_min,
            ROUND(AVG(t.total_amount), 2) AS avg_total_amount
        FROM trips t
        JOIN zones zp ON t.PULocationID = zp.LocationID
        JOIN zones zd ON t.DOLocationID = zd.LocationID
        WHERE zp.Borough NOT IN ('Unknown', 'N/A')
          AND zd.Borough NOT IN ('Unknown', 'N/A')
        GROUP BY zp.Borough, zp.Zone, zd.Borough, zd.Zone
        ORDER BY trip_count DESC
        LIMIT 10
    """,

    # KPI 4: Hành vi tiền tip theo phương thức thanh toán
    # Lưu ý nghiệp vụ TLC: Cash (2) không ghi nhận tiền tip qua đồng hồ nên để NULL tránh hiểu nhầm là 0%
    "kpi4_tip_by_payment_type": """
        WITH total AS (SELECT COUNT(*) AS all_trips FROM trips)
        SELECT
            t.payment_type,
            CASE t.payment_type
                WHEN 1 THEN 'Credit Card'
                WHEN 2 THEN 'Cash'
                WHEN 3 THEN 'No Charge'
                WHEN 4 THEN 'Dispute'
                WHEN 0 THEN 'Flex Fare / Unclassified'
                ELSE 'Other'
            END AS payment_label,
            COUNT(*) AS trip_count,
            ROUND(100.0 * COUNT(*) / MAX(total.all_trips), 2) AS trip_share_pct,
            ROUND(AVG(t.fare_amount), 2) AS avg_fare,
            CASE
                WHEN t.payment_type = 2 THEN NULL
                ELSE ROUND(100.0 * SUM(t.tip_amount) / SUM(t.fare_amount), 2)
            END AS recorded_tip_rate_pct
        FROM trips t
        CROSS JOIN total
        GROUP BY t.payment_type
        ORDER BY trip_count DESC
    """,

    # KPI 5: So sánh hoạt động Ngày thường (Weekday) và Cuối tuần (Weekend) theo trung bình ngày
    "kpi5_weekday_vs_weekend": """
        WITH daily AS (
            SELECT
                pickup_date,
                is_weekend,
                COUNT(*) AS daily_trips,
                SUM(total_amount) AS daily_revenue,
                AVG(trip_distance) AS daily_avg_distance,
                AVG(trip_duration_min) AS daily_avg_duration
            FROM trips
            GROUP BY pickup_date, is_weekend
        )
        SELECT
            CASE WHEN is_weekend THEN 'Weekend' ELSE 'Weekday' END AS day_type,
            COUNT(*) AS day_count,
            SUM(daily_trips) AS total_trips,
            ROUND(AVG(daily_trips), 2) AS avg_daily_trips,
            ROUND(AVG(daily_revenue), 2) AS avg_daily_revenue,
            ROUND(AVG(daily_avg_distance), 2) AS avg_distance_miles,
            ROUND(AVG(daily_avg_duration), 2) AS avg_duration_min
        FROM daily
        GROUP BY is_weekend
        ORDER BY is_weekend ASC
    """,

    # KPI 6: Tổng hợp quy mô chuyến, doanh thu và quãng đường đặc trưng theo từng Quận (Borough)
    "kpi6_borough_summary": """
        WITH total AS (SELECT COUNT(*) AS all_trips FROM trips)
        SELECT /*+ BROADCAST(z) */
            z.Borough,
            COUNT(*) AS trip_count,
            ROUND(100.0 * COUNT(*) / MAX(total.all_trips), 2) AS trip_share_pct,
            ROUND(SUM(t.total_amount), 2) AS total_revenue,
            ROUND(AVG(t.trip_distance), 2) AS avg_distance_miles,
            ROUND(AVG(t.trip_duration_min), 2) AS avg_duration_min,
            ROUND(AVG(t.total_amount), 2) AS avg_total_amount
        FROM trips t
        JOIN zones z ON t.PULocationID = z.LocationID
        CROSS JOIN total
        GROUP BY z.Borough
        ORDER BY trip_count DESC
    """,

    # KPI 7: Xu hướng sản lượng chuyến và doanh thu qua các tháng trong năm 2023
    "kpi7_monthly_trend": """
        SELECT
            pickup_month,
            COUNT(*) AS trip_count,
            ROUND(SUM(total_amount), 2) AS total_revenue,
            ROUND(AVG(fare_amount), 2) AS avg_fare,
            ROUND(AVG(trip_distance), 2) AS avg_distance_miles,
            ROUND(AVG(trip_duration_min), 2) AS avg_duration_min
        FROM trips
        GROUP BY pickup_month
        ORDER BY pickup_month ASC
    """,
}


def main() -> None:
    parser = argparse.ArgumentParser(description="Tính 7 KPI nghiệp vụ bằng Spark SQL.")
    parser.add_argument("--months", nargs="+", default=["1"], help="Tháng cần phân tích: 1 | 1-3 | 1-12")
    parser.add_argument("--hold-ui", type=int, default=0, help="Giữ Spark UI (:4040) mở thêm N giây")
    args = parser.parse_args()
    months = parse_months(args.months)

    for m in months:
        part_dir = PROCESSED_DIR / f"pickup_month={m}"
        if not part_dir.exists():
            raise FileNotFoundError(
                f"Chưa có dữ liệu sạch tháng {m} tại {part_dir}. Hãy chạy 02_prepare_input.py trước."
            )

    spark = (
        SparkSession.builder
        .appName("03-Analytics-SparkSQL-KPIs")
        .config("spark.executor.memory", "3g")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "12")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    trips_df = None
    try:
        t0 = time.perf_counter()
        print("\n" + "=" * 70)
        print(f"PHÂN TÍCH SPARK SQL KPIs — THÁNG: {months}")
        print("=" * 70)

        # 1. Đọc dữ liệu với Partition Pruning + Column Pruning và giữ trong bộ nhớ Worker (.cache)
        trips_df = (
            spark.read.parquet(str(PROCESSED_DIR))
            .filter(F.col("pickup_month").isin(months))
            .select(
                "pickup_month", "pickup_date", "pickup_hour", "is_weekend",
                "PULocationID", "DOLocationID", "payment_type",
                "fare_amount", "tip_amount", "total_amount",
                "trip_distance", "trip_duration_min",
            )
            .cache()
        )
        total_rows = trips_df.count()  # Kích hoạt nạp dữ liệu vào cache ngay lần đầu
        trips_df.createOrReplaceTempView("trips")

        zones_df = (
            spark.read.schema(ZONE_SCHEMA)
            .option("header", True)
            .csv(str(ZONE_LOOKUP_CSV))
        )
        F.broadcast(zones_df).createOrReplaceTempView("zones")

        print(f"  [Cache sẵn sàng] {total_rows:,} chuyến sạch | Nạp mất {time.perf_counter() - t0:.2f}s\n")

        # 2. Thực thi lần lượt 7 truy vấn KPI trên dữ liệu đã cache
        for kpi_name, sql_query in KPI_SQL.items():
            t_kpi = time.perf_counter()
            result_df = spark.sql(sql_query)
            out_file = KPI_OUT_DIR / f"{kpi_name}.csv"
            row_count = save_csv(result_df, out_file)
            dt = time.perf_counter() - t_kpi

            print(f"--- {kpi_name}.csv ({row_count} dòng | {dt:.2f}s) ---")
            result_df.show(min(row_count, 10), truncate=False)

        print(f"[OK] Đã xuất đủ {len(KPI_SQL)} bảng KPI tại: {KPI_OUT_DIR} (tổng thời gian: {time.perf_counter() - t0:.2f}s)")

        if args.hold_ui > 0:
            print(f"[UI] Giữ Spark UI tại http://localhost:4040 trong {args.hold_ui} giây...")
            time.sleep(args.hold_ui)
    finally:
        if trips_df is not None:
            trips_df.unpersist()
        spark.stop()


if __name__ == "__main__":
    main()
