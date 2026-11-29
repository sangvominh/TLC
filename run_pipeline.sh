#!/usr/bin/env bash
set -euo pipefail

# Chạy từ gốc repo rồi chuyển lệnh và các tên tệp tháng cho run.py.
cd -- "$(dirname -- "${BASH_SOURCE[0]}")"
exec python run.py pipeline "$@"
