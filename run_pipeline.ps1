<#
.SYNOPSIS
  Chạy tự động trọn gói quy trình NYC Yellow Taxi 2023 (Processing -> Analytics) trên Windows PowerShell.

.EXAMPLE
  .\run_pipeline.ps1                        # Chạy nhanh tháng mẫu 2023-01 có sẵn trong repo
  .\run_pipeline.ps1 -Months "1-12"         # Tải và chạy trọn bộ 12 tháng năm 2023 (~37.1 triệu dòng)
  .\run_pipeline.ps1 -Months "1-12" -WithBenchmark
#>

param(
    [string]$Months = "1",
    [switch]$WithBenchmark
)

$ErrorActionPreference = "Stop"
Set-Location -Path $PSScriptRoot

Write-Host "`n[1/5] Khởi động cụm Apache Spark Standalone (Docker)..." -ForegroundColor Cyan
docker compose up -d --build
Start-Sleep -Seconds 6

Write-Host "`n[2/5] Kiểm tra / tải dữ liệu NYC TLC năm 2023 (tháng: $Months)..." -ForegroundColor Cyan
python scripts/01_download_data.py --months $Months

Write-Host "`n[3/5] Chuẩn bị đầu vào chuẩn (Parquet sạch phân vùng theo pickup_month)..." -ForegroundColor Cyan
docker compose exec -T spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /workspace/scripts/02_prepare_input.py --months $Months

Write-Host "`n[4/5] Chạy phân tích 7 KPI nghiệp vụ bằng Spark SQL (Broadcast Join + Cache)..." -ForegroundColor Cyan
docker compose exec -T spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /workspace/scripts/03_analytics_kpis.py --months $Months

Write-Host "`n[5/5] Chạy phân cụm vùng taxi bằng K-Means (PySpark MLlib)..." -ForegroundColor Cyan
docker compose exec -T spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /workspace/scripts/04_analytics_clustering.py --months $Months

if ($WithBenchmark) {
    Write-Host "`n[Bonus] Chạy thực nghiệm mở rộng quy mô Spark vs Pandas..." -ForegroundColor Yellow
    $pyExe = if (Test-Path ".\.venv\Scripts\python.exe") { ".\.venv\Scripts\python.exe" } else { "python" }
    & $pyExe scripts/05_benchmark.py --scales 1 3 6 12 --repeats 2
}

Write-Host "`n[HOÀN TẤT] Toàn bộ kết quả đã xuất tại thư mục outputs/ !" -ForegroundColor Green
