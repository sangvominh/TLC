"""Chạy G2 và G3 trong cùng một phiên Spark."""

import argparse
import json
from pathlib import Path
from time import perf_counter

from pyspark.sql import SparkSession

from analyze import run_analysis
from clean import run_phase2


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cleaned", required=True)
    parser.add_argument("--lookup", required=True)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("inputs", nargs="+")
    args = parser.parse_args()
    started = perf_counter()
    print("[Spark] Đang khởi tạo phiên xử lý", flush=True)
    spark = (SparkSession.builder.appName("TLC-Yellow-Taxi")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "12").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    try:
        ready = perf_counter()
        print("[G2] Đang lọc và kiểm chứng Parquet trên HDFS", flush=True)
        cleaning = run_phase2(spark, args.inputs, args.cleaned)
        context = spark.sparkContext
        path = context._jvm.org.apache.hadoop.fs.Path(args.cleaned)
        fs = path.getFileSystem(context._jsc.hadoopConfiguration())
        cleaned_bytes = fs.getContentSummary(path).getLength()
        cleaned = perf_counter()
        print(f"[G2] {cleaning['input_rows']:,} dòng thô → {cleaning['output_rows']:,} dòng sạch"
              f" | {cleaned - ready:.1f}s",
              flush=True)
        print("[G3] Đang tính năm KPI", flush=True)
        kpis = run_analysis(spark, args.cleaned, args.lookup, args.output)
        report = {
            "seconds": {"spark_session": ready - started, "g2_clean": cleaned - ready,
                        "g3_kpis": perf_counter() - cleaned},
            "cleaning": cleaning,
            "parquet": {"cleaned_hdfs_bytes": cleaned_bytes},
            "kpis": kpis,
        }
        (args.output / "report.json").write_text(
            json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
