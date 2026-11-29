"""Chạy pipeline theo tháng và đo Pandas–Spark trên một tháng."""

import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import subprocess
import time
from urllib.request import urlopen
from uuid import uuid4

from scripts.ingest import HDFS, ingest, input_files


# Lấy thư mục chứa run.py làm gốc để tìm Compose, data và logs.
ROOT = Path(__file__).resolve().parent
NAMENODE_STATUS_URL = "http://127.0.0.1:9870/jmx?qry=Hadoop:service=NameNode,name=NameNodeInfo"
SPARK_STATUS_URL = "http://127.0.0.1:8080/json/"


def spark_submit(task, *args):
    """Nộp job và giữ nguyên mã lỗi do Spark trả về."""
    # Compose gắn ./src vào /opt/spark/work-dir trong container.
    # check=True làm pipeline dừng ở bước hiện tại nếu job Spark lỗi.
    subprocess.run([
        "docker", "compose", "exec", "-T", "spark-master", "/opt/spark/bin/spark-submit",
        "--master", "spark://spark-master:7077",
        "--conf", "spark.driver.extraJavaOptions=-Dlog4j.configurationFile=file:/opt/hadoop-conf/log4j2.properties",
        f"/opt/spark/work-dir/{task}.py", *args,
    ], cwd=ROOT, check=True)


def cluster_status():
    """Đọc trạng thái qua cổng UI đã mở trong Compose, không khởi động JVM phụ."""
    try:
        with urlopen(NAMENODE_STATUS_URL, timeout=3) as response:
            beans = json.load(response)["beans"]
        if not beans:
            return "NameNode đang khởi tạo metadata HDFS", "namenode"
        namenode_status = beans[0]
        if namenode_status["Safemode"]:
            return "NameNode đang ở safe mode", "namenode"
        if not json.loads(namenode_status["LiveNodes"]):
            return "DataNode chưa đăng ký với NameNode", "namenode datanode"
    except (OSError, ValueError, KeyError) as error:
        return f"Chưa đọc được trạng thái NameNode ({error})", "namenode"

    try:
        with urlopen(SPARK_STATUS_URL, timeout=3) as response:
            workers = json.load(response)["workers"]
        if any(worker["state"] == "ALIVE" for worker in workers):
            return None, None
        return "Spark Worker chưa đăng ký với Master", "spark-master spark-worker"
    except (OSError, ValueError, KeyError) as error:
        return f"Chưa đọc được trạng thái Spark Master ({error})", "spark-master"


def wait_for_cluster(timeout=180):
    """Chờ đến khi HDFS có thể ghi và Spark có Worker hoạt động."""
    deadline = time.monotonic() + timeout
    previous = None
    while True:
        reason, services = cluster_status()
        if reason is None:
            print("[G1] HDFS và Spark Worker đã sẵn sàng", flush=True)
            return
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            break
        if reason != previous:
            print(f"[G1] {reason}", flush=True)
            previous = reason
        time.sleep(min(3, remaining))
    raise RuntimeError(f"Hết {timeout} giây chờ cụm. {reason}. "
                       f"Xem docker compose logs --tail 50 {services}.")


def start_cluster():
    """Dựng cụm theo Compose và đợi các dịch vụ đăng ký."""
    started = time.monotonic()
    subprocess.run(["docker", "compose", "up", "-d"], cwd=ROOT, check=True)
    wait_for_cluster()
    return time.monotonic() - started


def run_pipeline(sources):
    """Nạp tệp, chạy Spark, rồi công bố cả thư mục kết quả một lần."""
    months = [path.stem.removeprefix("yellow_tripdata_")
              for path, _ in sources if path.suffix == ".parquet"]
    partition = "+".join(months)
    run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ") + "-" + uuid4().hex[:8]
    parent = Path("outputs") / partition
    pending = parent / f".pending-{run_id}"
    (ROOT / pending).mkdir(parents=True)
    try:
        startup = start_cluster()
        started = time.monotonic()
        inputs, lookup = ingest(sources)
        ingest_seconds = time.monotonic() - started
        cleaned = f"{HDFS}/user/tlc/cleaned/{partition}/{run_id}"
        spark_submit("pipeline", "--cleaned", cleaned, "--lookup", lookup,
                     "--output", "/" + pending.as_posix(), *inputs)
        report_path = ROOT / pending / "report.json"
        report = json.loads(report_path.read_text(encoding="utf-8"))
        report["run_id"] = run_id
        report["months"] = months
        report["seconds"].update(cluster_startup=startup, g1_ingest=ingest_seconds)
        report["parquet"]["input_bytes"] = sum(path.stat().st_size for path, _ in sources
                                               if path.suffix == ".parquet")
        report_path.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n",
                               encoding="utf-8")
        final = ROOT / parent / run_id
        (ROOT / pending).rename(final)
        print(f"[Pipeline] Hoàn tất. Kết quả nằm tại {final}", flush=True)
    except (Exception, KeyboardInterrupt):
        print(f"[Pipeline] Lượt chưa hoàn tất. Thư mục tạm: {ROOT / pending}", flush=True)
        raise


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("task", choices=["pipeline", "benchmark", "test"], nargs="?",
                        default="pipeline")
    parser.add_argument("--month", action="append", metavar="2023-MM",
                        help="Tháng chạy. Có thể lặp --month với pipeline.")
    parser.add_argument("--repeats", type=int, default=3, help="Số lượt đo benchmark")
    parser.add_argument("files", nargs="*", help="Tên tệp tháng, cách gọi cũ của pipeline")
    args = parser.parse_intermixed_args()
    if args.month and args.files:
        parser.error("Chọn --month hoặc tên tệp.")
    files = args.files or [f"yellow_tripdata_{month}.parquet" for month in (args.month or [])]
    if args.task != "pipeline" and len(files) > 1:
        parser.error("Tác vụ này nhận một tháng.")
    if args.repeats < 1:
        parser.error("--repeats phải lớn hơn 0.")
    try:
        sources = input_files(files, include_lookup=args.task == "pipeline")
        if args.task == "pipeline":
            run_pipeline(sources)
        elif args.task == "test":
            spark_submit("test", f"{HDFS}/user/tlc/raw/{sources[0][0].name}")
        else:
            from src.benchmark import run_benchmark
            run_benchmark(sources[0][0], args.repeats, ROOT, start_cluster, spark_submit)
    except subprocess.CalledProcessError as error:
        print(f"[{args.task}] Lệnh kết thúc với mã lỗi {error.returncode}.", flush=True)
        return error.returncode
    except (OSError, ValueError, RuntimeError) as error:
        print(f"[{args.task}] {error}", flush=True)
        return 1
    except KeyboardInterrupt:
        return 130
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
