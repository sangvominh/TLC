"""
Bước 04 (Trọng tâm 2 — Processing -> Analytics): Phân cụm các vùng taxi NYC bằng K-Means (PySpark MLlib).

Ý nghĩa nghiệp vụ & học thuật:
  - Chuyển từ thống kê mô tả (SQL) sang khai phá dữ liệu không giám sát (Unsupervised Learning).
  - Gom các vùng đón khách (Taxi Zones) thành các nhóm có hành vi vận hành giống nhau dựa trên 6 đặc trưng:
      1. log10(trip_count) : Quy mô nhu cầu đón khách (dùng log10 để giảm độ lệch giữa Manhattan và ngoại ô)
      2. avg_distance      : Quãng đường di chuyển trung bình (dặm)
      3. avg_duration_min  : Thời lượng chuyến đi trung bình (phút)
      4. avg_fare          : Giá cước trung bình (USD)
      5. avg_speed_mph     : Tốc độ lưu thông trung bình (mph — phản ánh mức độ ùn tắc/cao tốc)
      6. weekend_share_pct : Tỷ lệ chuyến đi dịp cuối tuần (% — phân biệt khu văn phòng và khu giải trí/dân cư)
  - Chuẩn hóa Z-score (StandardScaler) trước khi chạy K-Means để các đơn vị đo khác nhau có trọng số công bằng.
  - Đo thực nghiệm Silhouette Score và Inertia (Training Cost) cho K = 2..6 để biện minh khoa học cho số cụm K.

Cách chạy:
  docker compose exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /workspace/scripts/04_analytics_clustering.py --months 1
"""

import argparse
import csv
import time
from pathlib import Path
from pyspark.ml.clustering import KMeans
from pyspark.ml.evaluation import ClusteringEvaluator
from pyspark.ml.feature import StandardScaler, VectorAssembler
from pyspark.sql import SparkSession, functions as F


PROCESSED_DIR = Path("/workspace/data/processed/yellow_2023")
ZONE_LOOKUP_CSV = Path("/workspace/data/raw/taxi_zone_lookup.csv")
CLUSTER_OUT_DIR = Path("/workspace/outputs/clusters")

ZONE_SCHEMA = "LocationID INT, Borough STRING, Zone STRING, service_zone STRING"
FEATURE_COLS = [
    "log_trip_count",
    "avg_distance",
    "avg_duration_min",
    "avg_fare",
    "avg_speed_mph",
    "weekend_share_pct",
]


def parse_months(tokens: list[str]) -> list[int]:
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


def save_csv(headers: list[str], rows: list[list], out_path: Path) -> None:
    out_path.parent.mkdir(parents=True, exist_ok=True)
    with out_path.open("w", encoding="utf-8", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(headers)
        writer.writerows(rows)


def main() -> None:
    parser = argparse.ArgumentParser(description="Phân cụm vùng taxi NYC bằng PySpark MLlib K-Means.")
    parser.add_argument("--months", nargs="+", default=["1"], help="Tháng cần phân tích: 1 | 1-3 | 1-12")
    parser.add_argument("--min-trips", type=int, default=30, help="Số chuyến tối thiểu mỗi vùng để đưa vào phân cụm")
    parser.add_argument("--k", type=int, default=0, help="Số cụm K cố định (mặc định 0 = tự chọn K có Silhouette tốt nhất trong 3..6)")
    args = parser.parse_args()
    months = parse_months(args.months)

    spark = (
        SparkSession.builder
        .appName("04-Analytics-MLlib-KMeans")
        .config("spark.executor.memory", "3g")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "12")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    scaled_df = None
    try:
        t0 = time.perf_counter()
        print("\n" + "=" * 72)
        print(f"PHÂN CỤM VÙNG TAXI BẰNG PYSPARK MLLIB K-MEANS — THÁNG: {months}")
        print("=" * 72)

        trips_df = (
            spark.read.parquet(str(PROCESSED_DIR))
            .filter(F.col("pickup_month").isin(months))
            .select("PULocationID", "trip_distance", "trip_duration_min", "fare_amount", "speed_mph", "is_weekend")
        )
        zones_df = spark.read.schema(ZONE_SCHEMA).option("header", True).csv(str(ZONE_LOOKUP_CSV))

        # 1. Tổng hợp đặc trưng vận hành cho từng vùng đón khách (lọc nhiễu vùng quá ít chuyến)
        zone_features_df = (
            trips_df.groupBy("PULocationID")
            .agg(
                F.count("*").alias("trip_count"),
                F.round(F.avg("trip_distance"), 2).alias("avg_distance"),
                F.round(F.avg("trip_duration_min"), 2).alias("avg_duration_min"),
                F.round(F.avg("fare_amount"), 2).alias("avg_fare"),
                F.round(F.avg("speed_mph"), 2).alias("avg_speed_mph"),
                F.round(100.0 * F.avg(F.col("is_weekend").cast("double")), 2).alias("weekend_share_pct"),
            )
            .filter(F.col("trip_count") >= args.min_trips)
            .join(F.broadcast(zones_df), F.col("PULocationID") == F.col("LocationID"), "inner")
            .filter(~F.col("Borough").isin("Unknown", "N/A"))
            .withColumn("log_trip_count", F.round(F.log10(F.col("trip_count")), 4))
        )

        # 2. Lắp ráp Vector và chuẩn hóa Z-score (mean=0, std=1)
        assembler = VectorAssembler(inputCols=FEATURE_COLS, outputCol="raw_features")
        assembled_df = assembler.transform(zone_features_df)

        scaler = StandardScaler(inputCol="raw_features", outputCol="features", withMean=True, withStd=True)
        scaled_df = scaler.fit(assembled_df).transform(assembled_df).cache()
        zone_count = scaled_df.count()
        print(f"  - Số vùng đủ điều kiện phân cụm (>= {args.min_trips} chuyến): {zone_count} vùng\n")

        # 3. Đánh giá K = 2..6 bằng Silhouette Score và Training Cost (WSSSE)
        evaluator = ClusteringEvaluator(featuresCol="features", predictionCol="cluster_id", metricName="silhouette")
        eval_rows = []
        models = {}

        print("--- Đánh giá lựa chọn số cụm K (K = 2..6) ---")
        for k_val in range(2, 7):
            kmeans = KMeans(featuresCol="features", predictionCol="cluster_id", k=k_val, seed=42, maxIter=50)
            model = kmeans.fit(scaled_df)
            preds = model.transform(scaled_df)
            silhouette = evaluator.evaluate(preds)
            inertia = model.summary.trainingCost
            models[k_val] = (model, silhouette, inertia)
            eval_rows.append([k_val, round(silhouette, 4), round(inertia, 2)])
            print(f"  K = {k_val} | Silhouette Score = {silhouette:.4f} | Training Cost (WSSSE) = {inertia:.2f}")

        save_csv(["k", "silhouette_score", "training_cost_wssse"], eval_rows, CLUSTER_OUT_DIR / "kmeans_k_evaluation.csv")

        # Mặc định chọn K trong {3, 4, 5, 6} có Silhouette cao nhất (K >= 3 để phân tách rõ hơn 2 nhóm thô)
        best_k = args.k if args.k >= 2 else max(range(3, 7), key=lambda k_val: models[k_val][1])
        best_model, best_sil, _ = models[best_k]
        print(f"\n  => Chọn mô hình K = {best_k} (Silhouette = {best_sil:.4f})\n")

        clustered_df = best_model.transform(scaled_df)

        # 4. Tạo bảng hồ sơ đặc trưng từng cụm (Cluster Profiles) kèm 3 vùng tiêu biểu nhất mỗi cụm
        profile_df = (
            clustered_df.groupBy("cluster_id")
            .agg(
                F.count("*").alias("zone_count"),
                F.sum("trip_count").alias("total_trips"),
                F.round(F.avg("avg_distance"), 2).alias("cluster_avg_distance"),
                F.round(F.avg("avg_duration_min"), 2).alias("cluster_avg_duration_min"),
                F.round(F.avg("avg_fare"), 2).alias("cluster_avg_fare"),
                F.round(F.avg("avg_speed_mph"), 2).alias("cluster_avg_speed_mph"),
                F.round(F.avg("weekend_share_pct"), 2).alias("cluster_weekend_pct"),
            )
            .orderBy(F.desc("total_trips"))
        )

        print("--- Hồ sơ đặc trưng các cụm vùng taxi (Cluster Profiles) ---")
        profile_df.show(truncate=False)

        # Lấy top 3 vùng đông chuyến nhất của mỗi cụm làm ví dụ minh họa dễ hiểu trong báo cáo
        all_zones = (
            clustered_df.select(
                "LocationID", "Borough", "Zone", "cluster_id",
                "trip_count", "avg_distance", "avg_duration_min",
                "avg_fare", "avg_speed_mph", "weekend_share_pct",
            )
            .orderBy("cluster_id", F.desc("trip_count"))
            .collect()
        )

        top_examples = {}
        for r in all_zones:
            cid = r["cluster_id"]
            top_examples.setdefault(cid, [])
            if len(top_examples[cid]) < 3:
                top_examples[cid].append(f"{r['Zone']} ({r['Borough']})")

        profile_rows = [
            [
                r["cluster_id"], r["zone_count"], r["total_trips"],
                r["cluster_avg_distance"], r["cluster_avg_duration_min"],
                r["cluster_avg_fare"], r["cluster_avg_speed_mph"],
                r["cluster_weekend_pct"], "; ".join(top_examples.get(r["cluster_id"], [])),
            ]
            for r in profile_df.collect()
        ]
        save_csv(
            [
                "cluster_id", "zone_count", "total_trips",
                "avg_distance_miles", "avg_duration_min", "avg_fare_usd",
                "avg_speed_mph", "avg_weekend_pct", "top_example_zones",
            ],
            profile_rows,
            CLUSTER_OUT_DIR / "cluster_summary_profiles.csv",
        )

        assignment_rows = [
            [
                r["LocationID"], r["Borough"], r["Zone"], r["cluster_id"],
                r["trip_count"], r["avg_distance"], r["avg_duration_min"],
                r["avg_fare"], r["avg_speed_mph"], r["weekend_share_pct"],
            ]
            for r in all_zones
        ]
        save_csv(
            [
                "LocationID", "Borough", "Zone", "cluster_id",
                "trip_count", "avg_distance", "avg_duration_min",
                "avg_fare", "avg_speed_mph", "weekend_share_pct",
            ],
            assignment_rows,
            CLUSTER_OUT_DIR / "zone_cluster_assignments.csv",
        )

        print(f"[OK] Đã lưu 3 bảng kết quả phân cụm tại: {CLUSTER_OUT_DIR} (tổng thời gian: {time.perf_counter() - t0:.2f}s)")
    finally:
        if scaled_df is not None:
            scaled_df.unpersist()
        spark.stop()


if __name__ == "__main__":
    main()
