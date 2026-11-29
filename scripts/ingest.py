"""Nạp các tệp đầu vào từ volume cục bộ vào HDFS."""

import argparse
from pathlib import Path
import re
import subprocess


RAW_DIR = "/user/tlc/raw"
# Tách CSV khỏi thư mục dùng để đọc Parquet.
LOOKUP_DIR = "/user/tlc/reference"
LOOKUP_FILE = "taxi_zone_lookup.csv"
DEFAULT_FILE = "yellow_tripdata_2023-01.parquet"
PARQUET_NAME = re.compile(r"yellow_tripdata_2023-(0[1-9]|1[0-2])\.parquet")
LOCAL_RAW = Path(__file__).resolve().parents[1] / "data" / "raw"
ROOT = LOCAL_RAW.parents[1]
HDFS = "hdfs://namenode:8020"


def namenode(*args, capture=False, check=True):
    """Chạy lệnh HDFS từ máy cá nhân thông qua container NameNode."""
    return subprocess.run(
        ["docker", "compose", "exec", "-T", "namenode", *args], cwd=ROOT, check=check,
        capture_output=capture, text=True, encoding="utf-8",
    )


def input_files(month_files, include_lookup=True):
    """Kiểm tra toàn bộ đầu vào trước khi nạp hay ghi đè đầu ra."""
    names = list(dict.fromkeys(month_files or [DEFAULT_FILE]))
    for name in names:
        if not PARQUET_NAME.fullmatch(name):
            raise ValueError(f"Tên tệp tháng không hợp lệ: {name}")
    files = [(LOCAL_RAW / name, RAW_DIR) for name in names]
    if include_lookup:
        files.append((LOCAL_RAW / LOOKUP_FILE, LOOKUP_DIR))
    for source, _ in files:
        if not source.is_file() or source.stat().st_size == 0:
            raise ValueError(f"Thiếu tệp hoặc tệp rỗng: {source}")
    return files


def hdfs_size(destination):
    """Một lệnh stat cho biết tệp đã có hay chưa và kích thước hiện tại."""
    result = namenode("hdfs", "dfs", "-stat", "%b", destination, capture=True, check=False)
    if result.returncode == 0:
        return int(result.stdout.strip())
    if "No such file or directory" in result.stderr:
        return None
    raise RuntimeError(f"Không đọc được {destination}: {result.stderr.strip()}")


def ingest(files):
    """Dùng lại đầu vào đã xác minh; chỉ khởi tạo thư mục và nạp tệp còn thiếu."""
    parquet_paths = []
    missing = []
    for source, directory in files:
        destination = f"{directory}/{source.name}"
        size = source.stat().st_size
        if directory == RAW_DIR:
            parquet_paths.append(f"{HDFS}{destination}")
        verified_size = hdfs_size(destination)
        if verified_size is None:
            missing.append((source, directory, destination, size))
        elif verified_size != size:
            raise ValueError(f"{destination}: HDFS có {verified_size} byte, tệp nguồn có {size} byte")
        else:
            print(f"[G1] Dùng lại {destination} ({size} byte)", flush=True)

    if missing:
        directories = list(dict.fromkeys(item[1] for item in missing))
        namenode("hdfs", "dfs", "-mkdir", "-p", *directories)
    for source, _, destination, size in missing:
        print(f"[G1] Đang nạp {source.name} → {destination}", flush=True)
        namenode("hdfs", "dfs", "-put", f"/local-data/raw/{source.name}", destination)
        if hdfs_size(destination) != size:
            raise RuntimeError(f"Kích thước tệp sau khi nạp không khớp: {destination}")
        print(f"[G1] Đã xác minh {destination} ({size} byte)", flush=True)
    return parquet_paths, f"{HDFS}{LOOKUP_DIR}/{LOOKUP_FILE}"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("files", nargs="*", help="Tên các tệp tháng trong data/raw")
    args = parser.parse_args()
    try:
        ingest(input_files(args.files))
    except (OSError, ValueError, RuntimeError, subprocess.CalledProcessError) as error:
        parser.exit(1, f"[G1] {error}\n")


if __name__ == "__main__":
    main()
