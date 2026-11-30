"""
Bước 00: Kiểm tra cụm Spark Standalone và đọc thử dữ liệu mẫu.
kết nối spark://spark-master:7077, yêu cầu 3g RAM Executor, kiểm tra đọc bảng vùng (265 dòng) và file mẫu tháng 2023-01 (3,066,766 dòng, 19 cột).
Cách chạy từ máy host (PowerShell / Terminal):
  docker compose exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /workspace/scripts/00_check_cluster.py

Thêm --hold-ui 60 ở cuối lệnh nếu muốn giữ Spark UI (http://localhost:4040) mở trong 60 giây để quan sát.
Có tham số --hold-ui <giây> để giữ cổng http://localhost:4040 không tự tắt sau khi job kết thúc (rất tiện để chụp ảnh minh chứng sau này).
"""

import argparse
import time
from pathlib import Path
from pyspark.sql import SparkSession


RAW_DIR = Path("/workspace/data/raw")
SAMPLE_PARQUET = RAW_DIR / "yellow_tripdata_2023-01.parquet"
ZONE_LOOKUP = RAW_DIR / "taxi_zone_lookup.csv"


def main():
    parser = argparse.ArgumentParser(description="Kiểm tra kết nối cụm Spark và dữ liệu mẫu.")
    parser.add_argument(
        "--hold-ui",
        type=int,
        default=0,
        help="Số giây giữ phiên Spark mở sau khi chạy xong để xem http://localhost:4040",
    )
    args = parser.parse_args()

    spark = (
        SparkSession.builder
        .appName("00-Check-Spark-Cluster")
        .config("spark.executor.memory", "3g")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    try:
        print("\n" + "=" * 60)
        print("1. THÔNG TIN CỤM SPARK")
        print("=" * 60)
        print(f"  - Spark version       : {spark.version}")
        print(f"  - Master URL          : {spark.sparkContext.master}")
        print(f"  - Default parallelism : {spark.sparkContext.defaultParallelism} cores")

        print("\n" + "=" * 60)
        print("2. KIỂM TRA BẢNG TRA CỨU VÙNG (taxi_zone_lookup.csv)")
        print("=" * 60)
        zones_df = spark.read.option("header", True).option("inferSchema", True).csv(str(ZONE_LOOKUP))
        print(f"  - Số vùng tra cứu     : {zones_df.count():,} dòng")
        zones_df.show(5, truncate=False)

        print("=" * 60)
        print("3. KIỂM TRA DỮ LIỆU MẪU (yellow_tripdata_2023-01.parquet)")
        print("=" * 60)
        trips_df = spark.read.parquet(str(SAMPLE_PARQUET))
        print(f"  - Tổng số chuyến thô  : {trips_df.count():,} dòng")
        print(f"  - Số cột trong schema : {len(trips_df.columns)} cột")
        trips_df.printSchema()

        print("[OK] Cụm Spark hoạt động bình thường và đọc dữ liệu thành công!")

        if args.hold_ui > 0:
            print(f"\n[UI] Đang giữ Spark UI mở tại http://localhost:4040 trong {args.hold_ui} giây...")
            time.sleep(args.hold_ui)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
