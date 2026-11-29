#!/usr/bin/env bash
# Chạy tự động trọn gói quy trình NYC Yellow Taxi 2023 (Processing -> Analytics) trên Git Bash / Linux / macOS.
# Ví dụ:
#   bash run_pipeline.sh                  # Chạy nhanh tháng mẫu 2023-01 có sẵn
#   bash run_pipeline.sh 1-12             # Tải và chạy trọn bộ 12 tháng năm 2023
#   bash run_pipeline.sh 1-12 --benchmark # Chạy cả 12 tháng kèm thực nghiệm Spark vs Pandas

set -euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")"

MONTHS="${1:-1}"
BENCHMARK="${2:-}"

echo "[1/5] Khởi động cụm Apache Spark Standalone (Docker)..."
docker compose up -d --build
sleep 6

echo "[2/5] Kiểm tra / tải dữ liệu NYC TLC năm 2023 (tháng: ${MONTHS})..."
python scripts/01_download_data.py --months "${MONTHS}"

echo "[3/5] Chuẩn bị đầu vào chuẩn (Parquet sạch phân vùng theo pickup_month)..."
docker compose exec -T spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /workspace/scripts/02_prepare_input.py --months "${MONTHS}"

echo "[4/5] Chạy phân tích 7 KPI nghiệp vụ bằng Spark SQL (Broadcast Join + Cache)..."
docker compose exec -T spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /workspace/scripts/03_analytics_kpis.py --months "${MONTHS}"

echo "[5/5] Chạy phân cụm vùng taxi bằng K-Means (PySpark MLlib)..."
docker compose exec -T spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /workspace/scripts/04_analytics_clustering.py --months "${MONTHS}"

if [[ "${BENCHMARK}" == "--benchmark" ]]; then
    echo "[Bonus] Chạy thực nghiệm mở rộng quy mô Spark vs Pandas..."
    if [[ -x ".venv/Scripts/python.exe" ]]; then
        .venv/Scripts/python.exe scripts/05_benchmark.py --scales 1 3 6 12 --repeats 2
    else
        python3 scripts/05_benchmark.py --scales 1 3 6 12 --repeats 2
    fi
fi

echo "[HOÀN TẤT] Toàn bộ kết quả đã xuất tại thư mục outputs/ !"
