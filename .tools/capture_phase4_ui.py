"""Capture the actual local Spark UI with installed Chrome, without desktop capture."""
from pathlib import Path
import subprocess
import sys

url, destination = sys.argv[1:]
target = Path(destination).resolve()
project = Path(__file__).resolve().parent.parent
if project not in target.parents or not url.startswith("http://localhost:"):
    raise ValueError("Expected local UI and a screenshot inside this workspace")
target.parent.mkdir(parents=True, exist_ok=True)
command = [r"C:\Program Files\Google\Chrome\Application\chrome.exe", "--headless=new",
           "--disable-gpu", "--no-first-run", "--no-default-browser-check", "--hide-scrollbars",
           "--window-size=1500,1100", "--virtual-time-budget=8000",
           "--user-data-dir=" + str(project / ".tools/phase4-browser"),
           "--screenshot=" + str(target), url]
result = subprocess.run(command, stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=35,
                        creationflags=subprocess.CREATE_NO_WINDOW)
(project / ".tools/phase4-capture.log").write_bytes(result.stdout + result.stderr)
if result.returncode or not target.is_file():
    raise RuntimeError(result.stderr.decode("utf-8", errors="replace")[-3000:])
print(str(target), target.stat().st_size, "bytes")
