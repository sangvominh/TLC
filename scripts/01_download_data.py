"""
Bước 01: Tải dữ liệu NYC Yellow Taxi 2023 và bảng vùng từ nguồn chính thức NYC TLC.

Tải qua tệp tạm .part trước khi đổi tên — nếu rớt mạng giữa chừng sẽ không để lại tệp hỏng trong data/raw/

Chạy trực tiếp trên máy host (không cần thư viện ngoài, chỉ dùng Python chuẩn):
  python scripts/01_download_data.py --months 1          # Kiểm tra / tải tháng 1
  python scripts/01_download_data.py --months 1-3        # Tải tháng 1 đến tháng 3
  python scripts/01_download_data.py --months 1-12       # Tải trọn bộ 12 tháng năm 2023
"""

import argparse
import shutil
import urllib.request
from pathlib import Path


ROOT_DIR = Path(__file__).resolve().parents[1]
RAW_DIR = ROOT_DIR / "data" / "raw"

BASE_TRIP_URL = "https://d37ci6vzurychx.cloudfront.net/trip-data"
ZONE_LOOKUP_URL = "https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv"
USER_AGENT = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) TLC-BigData-Project/1.0"


def parse_months(tokens: list[str]) -> list[int]:
    """Hỗ trợ nhập linh hoạt: '1', '1 2 3', hoặc khoảng '1-3', '1-12'."""
    months = set()
    for token in tokens:
        for part in token.split(","):
            part = part.strip()
            if not part:
                continue
            if "-" in part:
                start_s, end_s = part.split("-", 1)
                start, end = int(start_s), int(end_s)
                if not (1 <= start <= end <= 12):
                    raise ValueError(f"Khoảng tháng không hợp lệ: {part} (chấp nhận 1-12)")
                months.update(range(start, end + 1))
            else:
                m = int(part)
                if not (1 <= m <= 12):
                    raise ValueError(f"Tháng không hợp lệ: {m} (chấp nhận 1-12)")
                months.add(m)
    return sorted(months)


def download_file(url: str, target_path: Path, force: bool = False) -> None:
    """Tải tệp an toàn qua tệp tạm .part để tránh hỏng tệp nếu rớt mạng giữa chừng."""
    RAW_DIR.mkdir(parents=True, exist_ok=True)

    if target_path.exists() and target_path.stat().st_size > 0 and not force:
        size_mb = target_path.stat().st_size / (1024 * 1024)
        print(f"  [Đã có] {target_path.name} ({size_mb:.2f} MB) -> bỏ qua.")
        return

    temp_path = target_path.with_suffix(target_path.suffix + ".part")
    print(f"  [Đang tải] {target_path.name} từ {url} ...")

    req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
    try:
        with urllib.request.urlopen(req, timeout=120) as response, temp_path.open("wb") as out_file:
            shutil.copyfileobj(response, out_file, length=1024 * 1024)
        temp_path.replace(target_path)
        size_mb = target_path.stat().st_size / (1024 * 1024)
        print(f"  [Hoàn tất] {target_path.name} ({size_mb:.2f} MB)")
    except Exception:
        if temp_path.exists():
            temp_path.unlink()
        raise


def main() -> None:
    parser = argparse.ArgumentParser(description="Tải dữ liệu NYC Yellow Taxi 2023 về data/raw/.")
    parser.add_argument(
        "--months",
        nargs="+",
        default=["1"],
        help="Các tháng năm 2023 cần tải, ví dụ: 1 | 1 2 3 | 1-6 | 1-12 (mặc định: 1)",
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help="Tải đè lại kể cả khi tệp đã tồn tại trên máy",
    )
    args = parser.parse_args()

    months = parse_months(args.months)
    print("=" * 60)
    print(f"TẢI DỮ LIỆU NYC YELLOW TAXI 2023 — THÁNG: {months}")
    print("=" * 60)

    # 1. Luôn đảm bảo có bảng tra cứu vùng taxi_zone_lookup.csv
    download_file(ZONE_LOOKUP_URL, RAW_DIR / "taxi_zone_lookup.csv", force=args.force)

    # 2. Tải từng tệp Parquet theo danh sách tháng đã chọn
    for month in months:
        filename = f"yellow_tripdata_2023-{month:02d}.parquet"
        url = f"{BASE_TRIP_URL}/{filename}"
        download_file(url, RAW_DIR / filename, force=args.force)

    print("\n[OK] Toàn bộ tệp dữ liệu yêu cầu đã sẵn sàng tại:", RAW_DIR)


if __name__ == "__main__":
    main()
