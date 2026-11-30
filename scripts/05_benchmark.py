r"""
Bước 05 (Trọng tâm 3 — Thực nghiệm Big Data): So sánh hiệu năng & bộ nhớ giữa Spark và Pandas
trên đúng bài toán Analytics (Đọc Parquet phân vùng + Join bảng vùng + Tính 4 nhóm KPI)
qua các mức quy mô tăng dần: 1 tháng -> 3 tháng -> 6 tháng -> 12 tháng (~37 triệu dòng).

Các chỉ số đo lường:
  1. pandas_seconds       : Thời gian trung bình Pandas đọc Parquet + Merge bảng Zone + tính 4 KPI.
  2. pandas_peak_ram_mb   : Đỉnh bộ nhớ (Peak Working Set / Commit Memory) của tiến trình Pandas trên host.
  3. spark_uncached_s     : Thời gian Spark đọc từ Parquet phân vùng + Broadcast Join + tính 4 KPI (end-to-end).
  4. spark_cached_s       : Thời gian Spark tính 4 KPI khi dữ liệu đã nằm trong cache bộ nhớ phân tán.
  5. spark_worker_ram_mb  : Mức RAM thực tế của container Spark Worker (ổn định trong ngưỡng giới hạn).
  6. Kiểm chứng khớp số   : Đảm bảo cả hai công cụ ra cùng tổng số dòng và tổng doanh thu.

Cách chạy từ máy host (dùng Python trong .venv đã có pandas & pyarrow):
  .\.venv\Scripts\python.exe scripts/05_benchmark.py --scales 1 3 6 12 --repeats 2
"""

import argparse
import csv
import ctypes
import json
import math
import statistics
import subprocess
import sys
import threading
import time
from pathlib import Path


ROOT_DIR = Path(__file__).resolve().parents[1]
COLS = [
    "pickup_date", "pickup_hour", "is_weekend",
    "PULocationID", "payment_type",
    "fare_amount", "tip_amount", "total_amount",
]


def get_windows_peak_ram_mb() -> float:
    """Đọc đỉnh bộ nhớ thực tế của tiến trình Python hiện tại từ nhân Windows (không cần cài thêm thư viện)."""
    if sys.platform != "win32":
        import resource
        return round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024.0, 1)

    class PROCESS_MEMORY_COUNTERS(ctypes.Structure):
        _fields_ = [
            ("cb", ctypes.c_ulong),
            ("PageFaultCount", ctypes.c_ulong),
            ("PeakWorkingSetSize", ctypes.c_size_t),
            ("WorkingSetSize", ctypes.c_size_t),
            ("QuotaPeakPagedPoolUsage", ctypes.c_size_t),
            ("QuotaPagedPoolUsage", ctypes.c_size_t),
            ("QuotaPeakNonPagedPoolUsage", ctypes.c_size_t),
            ("QuotaNonPagedPoolUsage", ctypes.c_size_t),
            ("PagefileUsage", ctypes.c_size_t),
            ("PeakPagefileUsage", ctypes.c_size_t),
        ]

    counters = PROCESS_MEMORY_COUNTERS()
    counters.cb = ctypes.sizeof(counters)
    kernel32 = ctypes.windll.kernel32
    kernel32.GetCurrentProcess.restype = ctypes.c_void_p
    kernel32.K32GetProcessMemoryInfo.argtypes = [
        ctypes.c_void_p,
        ctypes.POINTER(PROCESS_MEMORY_COUNTERS),
        ctypes.c_ulong,
    ]
    kernel32.K32GetProcessMemoryInfo.restype = ctypes.c_int
    handle = kernel32.GetCurrentProcess()
    kernel32.K32GetProcessMemoryInfo(handle, ctypes.byref(counters), counters.cb)
    peak_bytes = max(counters.PeakWorkingSetSize, counters.PeakPagefileUsage)
    return round(peak_bytes / (1024 * 1024), 1)


def run_pandas_worker(n_months: int, repeats: int) -> dict:
    """Chạy trong tiến trình con độc lập để đo chính xác Peak RAM của từng mốc quy mô."""
    import pandas as pd

    processed_dir = ROOT_DIR / "data" / "processed" / "yellow_2023"
    zone_csv = ROOT_DIR / "data" / "raw" / "taxi_zone_lookup.csv"
    parquet_files = [
        f
        for m in range(1, n_months + 1)
        for f in sorted((processed_dir / f"pickup_month={m}").glob("*.parquet"))
    ]

    def workload():
        trips = pd.read_parquet(parquet_files, columns=COLS, engine="pyarrow")
        zones = pd.read_csv(zone_csv)

        # 1. KPI theo giờ
        hourly = trips.groupby("pickup_hour", as_index=False).agg(
            trip_count=("total_amount", "count"),
            revenue=("total_amount", "sum"),
        )
        # 2. KPI Top 10 vùng đón (Join bảng vùng trên toàn bộ tập chuyến đi)
        merged = trips.merge(zones, left_on="PULocationID", right_on="LocationID", how="inner")
        valid_zones = merged[~merged["Borough"].isin(["Unknown", "N/A"])]
        top10 = (
            valid_zones.groupby(["LocationID", "Borough", "Zone"], as_index=False)["total_amount"]
            .count()
            .nlargest(10, "total_amount")
        )
        # 3. KPI Tỷ lệ tip theo phương thức thanh toán
        non_cash = trips[trips["payment_type"] != 2]
        tip_summary = non_cash.groupby("payment_type", as_index=False).agg(
            fare_sum=("fare_amount", "sum"),
            tip_sum=("tip_amount", "sum"),
        )
        # 4. KPI Ngày thường vs Cuối tuần
        daily = trips.groupby(["pickup_date", "is_weekend"], as_index=False).agg(
            daily_trips=("total_amount", "count"),
            daily_rev=("total_amount", "sum"),
        )
        wk = daily.groupby("is_weekend", as_index=False).agg(
            avg_trips=("daily_trips", "mean"),
            avg_rev=("daily_rev", "mean"),
        )
        _ = (len(hourly), len(top10), len(tip_summary), len(wk))
        return int(len(trips)), float(trips["total_amount"].sum())

    timings = []
    rows_out, rev_out = 0, 0.0
    for _ in range(repeats):
        t0 = time.perf_counter()
        rows_out, rev_out = workload()
        timings.append(time.perf_counter() - t0)

    return {
        "status": "OK",
        "rows": rows_out,
        "total_revenue": round(rev_out, 2),
        "median_seconds": round(statistics.median(timings), 3),
        "peak_ram_mb": get_windows_peak_ram_mb(),
    }


def run_spark_worker(n_months: int, repeats: int) -> dict:
    """Chạy bên trong cụm Spark Standalone, đo cả chế độ đọc từ đĩa (Uncached) và từ Cache."""
    from pyspark.sql import SparkSession, functions as F

    processed_dir = Path("/workspace/data/processed/yellow_2023")
    zone_csv = Path("/workspace/data/raw/taxi_zone_lookup.csv")
    months = list(range(1, n_months + 1))

    t_init = time.perf_counter()
    spark = (
        SparkSession.builder
        .appName(f"05-Benchmark-Spark-{n_months}M")
        .config("spark.executor.memory", "3g")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "12")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    init_seconds = time.perf_counter() - t_init

    def run_four_queries():
        h = spark.sql("SELECT pickup_hour, COUNT(*), SUM(total_amount) FROM b_trips GROUP BY pickup_hour").collect()
        z = spark.sql("""
            SELECT /*+ BROADCAST(b_zones) */ b_zones.LocationID, b_zones.Borough, b_zones.Zone, COUNT(*) AS c
            FROM b_trips JOIN b_zones ON b_trips.PULocationID = b_zones.LocationID
            WHERE b_zones.Borough NOT IN ('Unknown', 'N/A')
            GROUP BY b_zones.LocationID, b_zones.Borough, b_zones.Zone
            ORDER BY c DESC LIMIT 10
        """).collect()
        p = spark.sql("""
            SELECT payment_type, SUM(tip_amount) / SUM(fare_amount)
            FROM b_trips WHERE payment_type <> 2 GROUP BY payment_type
        """).collect()
        w = spark.sql("""
            WITH d AS (
                SELECT pickup_date, is_weekend, COUNT(*) AS c, SUM(total_amount) AS r
                FROM b_trips GROUP BY pickup_date, is_weekend
            )
            SELECT is_weekend, AVG(c), AVG(r) FROM d GROUP BY is_weekend
        """).collect()
        return len(h) + len(z) + len(p) + len(w)

    try:
        zones_df = (
            spark.read.schema("LocationID INT, Borough STRING, Zone STRING, service_zone STRING")
            .option("header", True)
            .csv(str(zone_csv))
        )
        F.broadcast(zones_df).createOrReplaceTempView("b_zones")

        # Lượt làm nóng JVM & Catalyst Optimizer
        base_df = spark.read.parquet(str(processed_dir)).filter(F.col("pickup_month").isin(months)).select(*COLS)
        base_df.createOrReplaceTempView("b_trips")
        run_four_queries()

        # 1. Đo chế độ Uncached (quét trực tiếp Parquet mỗi lượt)
        uncached_times = []
        for _ in range(repeats):
            spark.catalog.clearCache()
            df = spark.read.parquet(str(processed_dir)).filter(F.col("pickup_month").isin(months)).select(*COLS)
            df.createOrReplaceTempView("b_trips")
            t0 = time.perf_counter()
            run_four_queries()
            uncached_times.append(time.perf_counter() - t0)

        # 2. Đo chế độ Cached (dữ liệu đã nạp trong RAM phân tán của Worker)
        cached_df = (
            spark.read.parquet(str(processed_dir))
            .filter(F.col("pickup_month").isin(months))
            .select(*COLS)
            .cache()
        )
        summary = cached_df.agg(F.count("*").alias("rows"), F.sum("total_amount").alias("rev")).first()
        cached_df.createOrReplaceTempView("b_trips")

        cached_times = []
        for _ in range(repeats):
            t0 = time.perf_counter()
            run_four_queries()
            cached_times.append(time.perf_counter() - t0)

        cached_df.unpersist()
        return {
            "rows": int(summary["rows"]),
            "total_revenue": round(float(summary["rev"]), 2),
            "session_init_s": round(init_seconds, 2),
            "uncached_median_s": round(statistics.median(uncached_times), 3),
            "cached_median_s": round(statistics.median(cached_times), 3),
        }
    finally:
        spark.stop()


def get_spark_worker_ram_mb() -> float:
    """Đọc mức sử dụng RAM hiện tại (MiB) của container tlc-spark-worker từ cgroup Linux."""
    cmd = ["docker", "compose", "exec", "-T", "spark-worker", "bash", "-c",
           "cat /sys/fs/cgroup/memory.current 2>/dev/null || cat /sys/fs/cgroup/memory/memory.usage_in_bytes"]
    res = subprocess.run(cmd, cwd=ROOT_DIR, capture_output=True, text=True, check=False)
    if res.returncode == 0 and res.stdout.strip().isdigit():
        return round(int(res.stdout.strip()) / (1024 * 1024), 1)
    return 0.0


def run_orchestrator(scales: list[int], repeats: int) -> None:
    out_csv = ROOT_DIR / "outputs" / "benchmarks" / "spark_vs_pandas_scaling.csv"
    out_csv.parent.mkdir(parents=True, exist_ok=True)

    print("\n" + "=" * 82)
    print(f"THỰC NGHIỆM MỞ RỘNG QUY MÔ SPARK VS PANDAS — MỐC THÁNG: {scales} (repeats={repeats})")
    print("=" * 82)

    headers = [
        "months_count", "clean_rows", "parquet_size_mb",
        "pandas_seconds", "pandas_throughput_rows_s", "pandas_peak_ram_mb",
        "spark_uncached_seconds", "spark_cached_seconds", "spark_cached_throughput_rows_s",
        "spark_worker_ram_mb", "spark_session_init_s", "results_match",
    ]
    results = []

    for n in scales:
        processed_dir = ROOT_DIR / "data" / "processed" / "yellow_2023"
        size_bytes = 0
        for m in range(1, n + 1):
            p_dir = processed_dir / f"pickup_month={m}"
            if not p_dir.exists():
                raise FileNotFoundError(f"Chưa có {p_dir}. Hãy chạy 02_prepare_input.py --months 1-{n} trước.")
            size_bytes += sum(f.stat().st_size for f in p_dir.glob("*.parquet"))
        size_mb = round(size_bytes / (1024 * 1024), 2)

        print(f"\n>>> Mốc {n:2d} tháng ({size_mb:.1f} MB Parquet sạch):", flush=True)

        # 1. Đo Pandas trong tiến trình con cô lập
        p_cmd = [sys.executable, str(Path(__file__).resolve()), "--worker", "pandas", "--n-months", str(n), "--repeats", str(repeats)]
        p_proc = subprocess.run(p_cmd, cwd=ROOT_DIR, capture_output=True, text=True)
        if p_proc.returncode != 0:
            pandas_info = {"status": "OOM_OR_ERROR", "rows": -1, "total_revenue": 0.0, "median_seconds": -1.0, "peak_ram_mb": -1.0}
            print(f"  [Pandas] Lỗi / Tràn bộ nhớ (mã {p_proc.returncode})")
        else:
            pandas_info = json.loads(p_proc.stdout.strip().splitlines()[-1])
            print(f"  [Pandas] {pandas_info['median_seconds']:.3f}s | Peak RAM: {pandas_info['peak_ram_mb']:.1f} MB")

        # 2. Đo Spark trên cụm Docker (kèm luồng lấy mẫu Peak RAM của container spark-worker khi đang chạy)
        peak_worker_ram = [0.0]
        stop_sampling = threading.Event()

        def sample_worker_ram():
            while not stop_sampling.is_set():
                cur = get_spark_worker_ram_mb()
                if cur > peak_worker_ram[0]:
                    peak_worker_ram[0] = cur
                stop_sampling.wait(0.4)

        sampler = threading.Thread(target=sample_worker_ram, daemon=True)
        sampler.start()
        s_cmd = [
            "docker", "compose", "exec", "-T", "spark-master",
            "/opt/spark/bin/spark-submit", "--master", "spark://spark-master:7077",
            "/workspace/scripts/05_benchmark.py", "--worker", "spark", "--n-months", str(n), "--repeats", str(repeats),
        ]
        try:
            s_proc = subprocess.run(s_cmd, cwd=ROOT_DIR, capture_output=True, text=True, check=True)
        finally:
            stop_sampling.set()
            sampler.join(timeout=2)

        spark_info = json.loads(s_proc.stdout.strip().splitlines()[-1])
        worker_ram_mb = peak_worker_ram[0] or get_spark_worker_ram_mb()
        print(
            f"  [Spark ] Uncached: {spark_info['uncached_median_s']:.3f}s | "
            f"Cached: {spark_info['cached_median_s']:.3f}s | Worker RAM: {worker_ram_mb:.1f} MB"
        )

        rows = spark_info["rows"]
        matched = (
            pandas_info["status"] == "OK"
            and pandas_info["rows"] == rows
            and math.isclose(pandas_info["total_revenue"], spark_info["total_revenue"], rel_tol=1e-6)
        )
        p_sec = pandas_info["median_seconds"]
        p_tput = round(rows / p_sec) if p_sec > 0 else 0
        s_tput = round(rows / spark_info["cached_median_s"]) if spark_info["cached_median_s"] > 0 else 0

        results.append([
            n, rows, size_mb,
            p_sec if p_sec > 0 else "OOM",
            p_tput if p_sec > 0 else "OOM",
            pandas_info["peak_ram_mb"] if pandas_info["peak_ram_mb"] > 0 else "OOM",
            spark_info["uncached_median_s"],
            spark_info["cached_median_s"],
            s_tput,
            worker_ram_mb,
            spark_info["session_init_s"],
            matched,
        ])

    with out_csv.open("w", encoding="utf-8", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(headers)
        writer.writerows(results)

    print("\n" + "=" * 82)
    print(f"[OK] Đã lưu bảng kết quả thực nghiệm mở rộng tại: {out_csv}")


def main() -> None:
    parser = argparse.ArgumentParser(description="Benchmark Spark vs Pandas qua nhiều mốc tháng.")
    parser.add_argument("--worker", choices=["pandas", "spark"], help=argparse.SUPPRESS)
    parser.add_argument("--n-months", type=int, default=1, help=argparse.SUPPRESS)
    parser.add_argument("--scales", nargs="+", type=int, default=[1, 3, 6, 12], help="Các mốc số tháng cần đo")
    parser.add_argument("--repeats", type=int, default=2, help="Số lượt đo lặp lại mỗi mốc")
    args = parser.parse_args()

    if args.worker == "pandas":
        try:
            print(json.dumps(run_pandas_worker(args.n_months, args.repeats)))
        except MemoryError:
            raise SystemExit(137)
    elif args.worker == "spark":
        print(json.dumps(run_spark_worker(args.n_months, args.repeats)))
    else:
        run_orchestrator(args.scales, args.repeats)


if __name__ == "__main__":
    main()
