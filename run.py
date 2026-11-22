"""Chạy các bước Spark trong Docker bằng lệnh Python trên máy cá nhân."""

import argparse  # Đọc tác vụ từ lệnh người dùng nhập.
import subprocess  # Thực thi lệnh Docker từ Python.
import sys
from datetime import datetime, timezone
from pathlib import Path


def main():
    # Hiển thị tiếng Việt đúng trên terminal Windows.
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8", errors="replace")
        sys.stderr.reconfigure(encoding="utf-8", errors="replace")
    # Chọn tác vụ: clean (Phase 2), analyze (Phase 3), benchmark (Phase 4).
    # test/verify kiểm tra dữ liệu; không truyền tác vụ thì mặc định chạy clean.
    parser = argparse.ArgumentParser(description="Chạy Spark trong Docker.")
    parser.add_argument("task", nargs="?", default="clean",
                        choices=["clean", "test", "verify", "analyze", "benchmark"], help="Bước cần chạy (mặc định: clean).")
    parser.add_argument("--ui-wait", type=int, default=90, help="Benchmark: số giây giữ Spark UI để chụp ảnh.")
    args = parser.parse_args()  # Ví dụ: python run.py verify → task = "verify".
    if args.task == "benchmark":
        project = Path(__file__).resolve().parent
        # Mỗi lần đo có thư mục riêng, giữ lại số liệu các lần trước.
        run_id = datetime.now(timezone.utc).strftime("%Y%m%d-%H%M%S")
        local = project / "results/phase4" / run_id
        local.mkdir(parents=True)
        # local nằm trên máy Windows; remote nằm trong volume /data của Docker.
        remote = "/data/phase4/" + run_id
        print("Phase 4:", run_id, flush=True)
        try:
            # Chép đúng code hiện tại vào cả hai container, kể cả khi không dùng bind mount.
            for container in ("spark-worker", "spark-master"):
                subprocess.run(["docker", "cp", str(project / "src/benchmark.py"),
                                container + ":/tmp/tlc-benchmark.py"], check=True)
            # Pandas xử lý trong worker. Spark khởi chạy driver ở master và dùng executor ở worker.
            commands = [
                ["docker", "exec", "spark-worker", "python3", "/tmp/tlc-benchmark.py",
                 "--engine", "pandas", "--output", remote],
                ["docker", "exec", "spark-master", "/opt/spark/bin/spark-submit",
                 "--master", "spark://spark-master:7077", "/tmp/tlc-benchmark.py",
                 "--engine", "spark", "--output", remote, "--ui-wait", str(args.ui_wait)],
            ]
            # Chạy lần lượt để hai bên không tranh tài nguyên; lưu riêng log mỗi bên.
            # check=True sẽ dừng và báo lỗi nếu lệnh trong container thất bại.
            for name, command in zip(("pandas", "spark"), commands):
                print("Running:", name, flush=True)
                with (local / (name + ".log")).open("wb") as log:
                    subprocess.run(command, stdout=log, stderr=subprocess.STDOUT, check=True)
            # Lấy CSV/JSON về máy sau khi benchmark và đối chiếu kết quả đã hoàn tất.
            subprocess.run(["docker", "cp", "spark-master:" + remote + "/.", str(local)], check=True)
            # Hai file này chỉ dùng báo hiệu lúc chờ chụp UI, không cần trong bộ bàn giao.
            for marker in ("UI_READY", "STOP_UI"):
                (local / marker).unlink(missing_ok=True)
            print("PHASE 4 DONE:", local, flush=True)
            return 0
        except (subprocess.CalledProcessError, FileNotFoundError) as error:
            print("FAILED:", error, "\nLogs:", local, file=sys.stderr)
            return 1
    # Các tác vụ Phase 2/3 giữ cách chạy của main: gửi file tương ứng qua spark-submit.
    command = [
        "docker", "exec", "spark-master", "/opt/spark/bin/spark-submit",
        "--master", "spark://spark-master:7077",
        f"/opt/spark/work-dir/{args.task}.py",
    ]
    try:
        # Chờ Spark chạy xong và trả về mã kết quả (0 thường là thành công).
        return subprocess.call(command)
    except FileNotFoundError:
        # Máy chưa tìm thấy lệnh docker.
        print("Không tìm thấy Docker. Hãy cài Docker Desktop và mở lại terminal.")
        return 1
    except KeyboardInterrupt:
        return 130  # Người dùng ngắt lệnh bằng Ctrl+C.


if __name__ == "__main__":
    # Chạy main khi mở file trực tiếp và chuyển mã kết quả về terminal.
    raise SystemExit(main())
