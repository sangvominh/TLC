"""So sánh Pandas và Spark khi đọc một cột Parquet, đếm dòng và cộng quãng đường."""

import argparse
import json
from math import isclose
from pathlib import Path
from statistics import median
from tempfile import TemporaryDirectory
from time import perf_counter


def measure(work, repeats):
    expected = work()  # Chạy làm nóng một lượt trước khi đo.
    seconds = []
    for _ in range(repeats):
        start = perf_counter()
        result = work()
        seconds.append(perf_counter() - start)
        if result["rows"] != expected["rows"] or not isclose(
                result["distance_sum"], expected["distance_sum"], rel_tol=1e-8):
            raise RuntimeError("Kết quả thay đổi giữa các lượt đo.")
    return {"result": expected, "seconds": seconds, "median_seconds": median(seconds)}


def spark_benchmark(source, repeats, output):
    from pyspark.sql import SparkSession, functions as F

    start = perf_counter()
    spark = SparkSession.builder.appName("TLC-Benchmark").getOrCreate()
    session_seconds = perf_counter() - start
    spark.sparkContext.setLogLevel("WARN")
    try:
        def work():
            distance = F.col("trip_distance")
            row = spark.read.parquet(source).agg(
                F.count("*").alias("rows"),
                F.coalesce(F.sum(F.when(~F.isnan(distance), distance)), F.lit(0.0))
                .alias("distance_sum"),
            ).first()
            return row.asDict()

        result = measure(work, repeats)
        result["version"] = spark.version
        result["session_seconds"] = session_seconds
        output.write_text(json.dumps(result, indent=2), encoding="utf-8")
    finally:
        spark.stop()


def run_benchmark(source, repeats, root, start_cluster, spark_submit):
    try:
        import pandas as pd
        import pyarrow
    except ImportError as error:
        raise RuntimeError(
            "Thiếu pandas hoặc pyarrow trong Python đang chạy. "
            "Chạy: uv run --with pandas --with pyarrow run.py benchmark --month 2023-01"
        ) from error

    def pandas_work():
        data = pd.read_parquet(source, columns=["trip_distance"], engine="pyarrow")
        return {"rows": len(data), "distance_sum": float(data["trip_distance"].sum())}

    startup = start_cluster()
    output_root = root / "outputs" / "benchmarks"
    output_root.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(prefix=".pending-", dir=output_root) as temporary:
        staging = Path(temporary)
        container_report = "/" + (staging / "spark.json").relative_to(root).as_posix()
        spark_submit("benchmark", f"file:///data/raw/{source.name}", str(repeats), container_report)
        spark_result = json.loads((staging / "spark.json").read_text(encoding="utf-8"))
        pandas_result = measure(pandas_work, repeats)
        pandas_result.update(version=pd.__version__, pyarrow_version=pyarrow.__version__)
        left, right = pandas_result["result"], spark_result["result"]
        if left["rows"] != right["rows"] or not isclose(
                left["distance_sum"], right["distance_sum"], rel_tol=1e-8):
            raise RuntimeError(f"Pandas và Spark cho kết quả khác nhau: {left} / {right}")
        report = {"input": source.name, "input_bytes": source.stat().st_size,
                  "workload": "Read trip_distance, count rows, sum trip_distance ignoring null and NaN",
                  "warmup_runs": 1, "repeats": repeats, "cluster_startup_seconds": startup,
                  "pandas_host": pandas_result, "spark_docker": spark_result}
        target = output_root / f"{source.stem}-{staging.name.removeprefix('.pending-')}.json"
        temporary_report = staging / "benchmark.json"
        temporary_report.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
        temporary_report.replace(target)
    print(f"[Benchmark] Pandas {pandas_result['median_seconds']:.3f}s | "
          f"Spark {spark_result['median_seconds']:.3f}s | {target}", flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source")
    parser.add_argument("repeats", type=int)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    spark_benchmark(args.source, args.repeats, args.output)
