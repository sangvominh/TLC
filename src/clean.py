"""Giai đoạn 2: làm sạch và kiểm chứng dữ liệu Yellow Taxi."""

from datetime import datetime, timezone

from pyspark.sql import functions as F

from verify import validate_output


RULESET_VERSION = "phase2_v3_2023"
MAX_DURATION_MIN = 360
MAX_DISTANCE_MILES = 100
MAX_SPEED_MPH = 80


def cleaning_rules():
    """Các điều kiện giữ chuyến và biểu thức thời lượng dùng chung."""
    pickup = F.col("tpep_pickup_datetime")
    dropoff = F.col("tpep_dropoff_datetime")

    # Tính phút từ micro giây để giữ chính xác cả chuyến có phần lẻ của giây.
    duration = (
        F.unix_micros(dropoff.cast("timestamp"))
        - F.unix_micros(pickup.cast("timestamp"))
    ) / 60_000_000.0
    speed = F.try_divide(F.col("trip_distance") * 60.0, duration)

    # Dùng khoảng timestamp để điều kiện năm có thể được đẩy xuống bộ đọc Parquet.
    rules = [
        ("dropoff > pickup", dropoff > pickup),
        ("0 < trip_duration_min <= 360", (duration > 0) & (duration <= MAX_DURATION_MIN)),
        ("pickup_year = 2023",
         (pickup >= F.lit("2023-01-01").cast("timestamp"))
         & (pickup < F.lit("2024-01-01").cast("timestamp"))),
        ("0 < trip_distance <= 100",
         (F.col("trip_distance") > 0) & (F.col("trip_distance") <= MAX_DISTANCE_MILES)),
        ("speed_mph <= 80", speed <= MAX_SPEED_MPH),
        ("fare_amount > 0",
         (F.col("fare_amount") > 0) & ~F.isnan("fare_amount")),
        ("PULocationID is not null", F.col("PULocationID").isNotNull()),
        ("DOLocationID is not null", F.col("DOLocationID").isNotNull()),
    ]

    return rules, duration


def run_phase2(spark, input_path, output_path):
    """Lọc một lần và xuất cả thống kê loại tuần tự lẫn lỗi độc lập."""
    input_files = [input_path] if isinstance(input_path, str) else list(input_path)
    source = spark.read.option("pathGlobFilter", "*.parquet").parquet(*input_files)
    pickup = F.col("tpep_pickup_datetime")
    passenger = F.col("passenger_count")
    rules, duration = cleaning_rules()

    # Ghép điều kiện để nhánh làm sạch chỉ có một phép lọc sau khi đọc.
    valid = F.lit(True)
    counters = [F.count("*").alias("input_rows")]
    for index, (_, condition) in enumerate(rules):
        # Bộ đếm after_i chỉ tính chuyến vượt qua mọi quy tắc từ đầu đến bước i.
        valid = valid & condition
        counters.append(F.count(F.when(valid, 1)).alias(f"after_{index}"))
    cleaned = (
        source.filter(valid)
        # Giữ chuyến để bảo toàn doanh thu khi chuẩn hóa số khách.
        .withColumn("passenger_count",
                    F.when((passenger == 0) | (passenger > 6), F.lit(None))
                    .otherwise(passenger).cast("int"))
        .withColumn("RatecodeID", F.col("RatecodeID").cast("int"))
        .withColumn("trip_duration_min", duration)
        .withColumn("pickup_date", F.to_date(pickup))
        .withColumn("pickup_hour", F.hour(pickup))
        .withColumn("pickup_month", F.month(pickup))
        .withColumn("is_weekend", F.dayofweek(pickup).isin(1, 7))
    )

    # Các nhóm lỗi độc lập có thể chồng lấn. Chỉ đánh giá tốc độ khi tính được.
    speed = F.try_divide(F.col("trip_distance") * 60.0, duration)
    raw_issues = {
        "invalid_time": ~F.coalesce(rules[0][1] & rules[1][1] & rules[2][1], F.lit(False)),
        "invalid_distance": ~F.coalesce(rules[3][1], F.lit(False)),
        "speed_over_limit": ((duration > 0) & (F.col("trip_distance") > 0)
                             & ~F.isnan("trip_distance") & (speed > MAX_SPEED_MPH)),
        "invalid_fare": ~F.coalesce(rules[5][1], F.lit(False)),
        "passenger_zero_or_over_six": (passenger == 0) | (passenger > 6),
        "missing_location": ~(rules[6][1] & rules[7][1]),
    }
    counters.extend(F.count(F.when(condition, 1)).alias(name)
                    for name, condition in raw_issues.items())
    counters.extend([
        F.count(F.when(valid & (passenger == 0), 1)).alias("passenger_zero"),
        F.count(F.when(valid & (passenger > 6), 1)).alias("passenger_over_six"),
        F.count(F.when(valid & passenger.isNull(), 1)).alias("passenger_null"),
    ])
    # Spark tính các bộ đếm trên dữ liệu thô và chỉ trả về một dòng tổng hợp.
    valid_month = F.when(valid, F.month(pickup))
    counters.extend([F.min(valid_month).alias("first_month"), F.max(valid_month).alias("last_month")])
    counts = source.agg(*counters).first().asDict()

    rows_in = counts["input_rows"]
    rule_report = []
    for index, (name, _) in enumerate(rules):
        rows_out = counts[f"after_{index}"]
        # Chênh lệch với bước trước là số dòng bị loại lần đầu ở bước này.
        rule_report.append({
            "rule": name,
            "rows_in": rows_in,
            "rows_out": rows_out,
            "rows_removed": rows_in - rows_out,
        })
        rows_in = rows_out

    # Tính số tháng ngay trong thống kê thô để tránh một lượt đọc riêng.
    partitioning = "pickup_month" if counts["first_month"] != counts["last_month"] else "none"
    writer = cleaned.write.mode("errorifexists")
    if partitioning == "pickup_month":
        writer = writer.partitionBy("pickup_month")
    writer.parquet(output_path)

    changed = counts["passenger_zero"] + counts["passenger_over_six"]
    # 5. Đọc lại đầu ra để kiểm chứng trước khi lưu báo cáo.
    validation = validate_output(
        spark, output_path, valid, duration, rows_in, counts["passenger_null"] + changed)
    return {
        "ruleset_version": RULESET_VERSION,
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "input_path": input_files[0] if len(input_files) == 1 else None,
        "input_files": input_files,
        "output_path": output_path,
        "input_schema": [{"name": field.name, "type": field.dataType.simpleString()}
                         for field in source.schema],
        "input_rows": counts["input_rows"],
        "output_rows": rows_in,
        "rows_removed_total": counts["input_rows"] - rows_in,
        "rules": rule_report,
        "raw_quality": {name: counts[name] for name in raw_issues},
        "transformations": {
            "passenger_count": {
                "rows_changed_to_null": changed,
                "zero_to_null": counts["passenger_zero"],
                "over_six_to_null": counts["passenger_over_six"],
                "existing_null_rows": counts["passenger_null"],
                "output_null_rows": counts["passenger_null"] + changed,
                "output_type": "integer",
            },
            "RatecodeID": {"output_type": "integer", "keep_99": True},
        },
        "added_columns": ["trip_duration_min", "pickup_date", "pickup_hour",
                          "pickup_month", "is_weekend"],
        "partitioning": partitioning,
        "validation": validation,
    }
