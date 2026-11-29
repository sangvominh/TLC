"""Đọc và kiểm chứng dữ liệu sạch đã ghi trên HDFS."""

from pyspark.sql import functions as F


def validate_output(spark, output_path, valid, duration, expected_rows, expected_nulls):
    """Đọc lại Parquet để kiểm chứng dữ liệu thực sự đã ghi trên đĩa."""
    written = spark.read.parquet(output_path)
    # Gom các trường hợp sai quy tắc hoặc sai cột được tính thêm.
    bad = ~F.coalesce(valid, F.lit(False))
    bad = bad | (F.col("passenger_count") == 0) | (F.col("passenger_count") > 6)
    features = {
        "trip_duration_min": duration,
        "pickup_date": F.to_date("tpep_pickup_datetime"),
        "pickup_hour": F.hour("tpep_pickup_datetime"),
        "pickup_month": F.month("tpep_pickup_datetime"),
        "is_weekend": F.dayofweek("tpep_pickup_datetime").isin(1, 7),
    }
    for name, expected in features.items():
        bad = bad | ~F.col(name).eqNullSafe(expected)
    result = written.agg(
        F.count("*").alias("output_rows"),
        F.count(F.when(bad, 1)).alias("invalid_rows"),
        F.count(F.when(F.col("passenger_count").isNull(), 1)).alias("null_passengers"),
        F.count(F.when(F.col("RatecodeID") == 99, 1)).alias("ratecode_99_rows"),
    ).first().asDict()
    expected_types = {
        "passenger_count": "int", "RatecodeID": "int", "trip_duration_min": "double",
        "pickup_date": "date", "pickup_hour": "int", "pickup_month": "int",
        "is_weekend": "boolean",
    }
    types_ok = all(written.schema[name].dataType.simpleString() == expected
                   for name, expected in expected_types.items())
    # Kiểm tra cả kiểu cột sinh ra để phát hiện sai schema khi đọc lại.
    if (result["output_rows"] != expected_rows or result["invalid_rows"] != 0
            or result["null_passengers"] != expected_nulls or not types_ok):
        raise RuntimeError(f"Kiểm chứng dữ liệu đầu ra không đạt: {result}; đúng kiểu cột: {types_ok}")
    result["passed"] = True
    result["schema"] = [{"name": field.name, "type": field.dataType.simpleString()}
                        for field in written.schema]
    return result
