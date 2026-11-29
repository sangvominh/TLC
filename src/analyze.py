"""Giai đoạn 3: tính năm KPI từ Parquet sạch và bảng vùng TLC."""

import csv
import shutil
from pathlib import Path

ZONE_SCHEMA = "LocationID LONG, Borough STRING, Zone STRING, service_zone STRING"

KPI_QUERIES = {
    # KPI 1 giữ mã 99/null vì tổng tiền ghi nhận không cần biết mã biểu giá.
    "revenue_by_hour": """
        SELECT pickup_hour, ROUND(SUM(total_amount), 2) AS revenue
        FROM trips
        GROUP BY pickup_hour
        ORDER BY pickup_hour
    """,
    # KPI 2 giữ mã 99/null vì đếm chuyến theo vùng đón, khóa theo LocationID.
    "top10_zones": """
        SELECT z.LocationID, z.Borough, z.Zone, COUNT(*) AS trip_count
        FROM trips t
        JOIN zones z ON t.PULocationID = z.LocationID
        GROUP BY z.LocationID, z.Borough, z.Zone
        ORDER BY trip_count DESC, z.LocationID
        LIMIT 10
    """,
    # KPI 3 giữ mã 99/null vì chỉ cần tiền tip, cước và phương thức đã ghi nhận.
    # Cash và phương thức null không cho biết tip thực tế. Loại tip thiếu khỏi cả hai tổng.
    "tip_rate_by_payment": """
        WITH eligible AS (
            SELECT payment_type, fare_amount, tip_amount,
                   payment_type IS NOT NULL AND payment_type <> 2
                       AND tip_amount IS NOT NULL AND NOT ISNAN(tip_amount) AS has_recorded_tip
            FROM trips
        )
        SELECT payment_type, COUNT(*) AS trip_count,
               COUNT(CASE WHEN has_recorded_tip THEN 1 END) AS eligible_trip_count,
               ROUND(TRY_DIVIDE(
                   100.0 * SUM(CASE WHEN has_recorded_tip THEN tip_amount END),
                   SUM(CASE WHEN has_recorded_tip THEN fare_amount END)
               ), 2) AS recorded_tip_rate_pct
        FROM eligible
        GROUP BY payment_type
        ORDER BY payment_type NULLS LAST
    """,
    # KPI 4 giữ mã 99/null vì đo số chuyến và tiền ghi nhận trên các ngày có dữ liệu.
    "weekday_weekend": """
        WITH daily AS (
            SELECT pickup_date, is_weekend, COUNT(*) AS daily_trip_count,
                   SUM(total_amount) AS daily_revenue
            FROM trips
            GROUP BY pickup_date, is_weekend
        )
        SELECT CASE WHEN is_weekend THEN 'Weekend' ELSE 'Weekday' END AS day_type,
               COUNT(*) AS day_count,
               ROUND(AVG(daily_trip_count), 2) AS avg_daily_trip_count,
               ROUND(AVG(daily_revenue), 2) AS avg_daily_revenue
        FROM daily
        GROUP BY is_weekend
        ORDER BY is_weekend
    """,
    # KPI 5 giữ mã 99/null vì quãng đường không phụ thuộc mã biểu giá.
    "avg_distance_by_zone": """
        SELECT z.LocationID, z.Borough, z.Zone, COUNT(*) AS trip_count,
               ROUND(AVG(t.trip_distance), 2) AS avg_trip_distance
        FROM trips t
        JOIN zones z ON t.PULocationID = z.LocationID
        GROUP BY z.LocationID, z.Borough, z.Zone
        ORDER BY avg_trip_distance DESC, z.LocationID
    """,
}


def run_analysis(spark, cleaned_path, lookup_path, output_dir):
    """Đọc đúng Parquet sạch của lượt này và xuất năm tệp CSV có tên cố định."""
    # Năm KPI dùng chung các cột này. Cache bản gọn để tránh quét lại Parquet.
    trips = spark.read.parquet(cleaned_path).select(
        "pickup_hour", "pickup_date", "is_weekend", "PULocationID",
        "payment_type", "fare_amount", "tip_amount", "total_amount", "trip_distance",
    ).persist()
    trips.createOrReplaceTempView("trips")
    zones = (spark.read.schema(ZONE_SCHEMA).option("header", True)
             .option("mode", "FAILFAST").csv(lookup_path))
    zones.createOrReplaceTempView("zones")
    try:
        return write_kpis(spark, output_dir)
    finally:
        trips.unpersist()


def write_kpis(spark, output_dir):
    outputs = {}
    for name, query in KPI_QUERIES.items():
        result = spark.sql(query)
        temporary = Path(output_dir) / f".{name}"
        result.coalesce(1).write.option("header", True).csv(temporary.as_uri())
        parts = list(temporary.glob("part-*.csv"))
        if len(parts) != 1:
            raise RuntimeError(f"{name}: cần đúng một tệp CSV.")
        schema = [{"name": field.name, "type": field.dataType.simpleString()}
                  for field in result.schema]
        with parts[0].open(encoding="utf-8", newline="") as stream:
            rows = csv.reader(stream)
            header = next(rows, [])
            if header != result.columns:
                raise RuntimeError(f"{name}: header khác schema Spark.")
            count = 0
            for row in rows:
                if len(row) != len(header):
                    raise RuntimeError(f"{name}: có dòng sai số cột.")
                count += 1
        if not count:
            raise RuntimeError(f"{name}: CSV rỗng.")
        final = Path(output_dir) / f"{name}.csv"
        parts[0].replace(final)
        shutil.rmtree(temporary)
        outputs[name] = {"path": final.name, "rows": count, "schema": schema}
        print(f"[G3] {final.name} | {count} dòng", flush=True)
    return outputs
