import csv
import json
from pathlib import Path

reports = Path("reports")
csv_files = sorted(reports.glob("scan_*.csv"))
if not csv_files:
    raise SystemExit("No scan CSV found; refusing to publish an empty report.")

latest_csv = csv_files[-1]
with latest_csv.open(newline="", encoding="utf-8") as f:
    rows = list(csv.DictReader(f))

def convert(value):
    if value == "":
        return None
    if value == "True":
        return True
    if value == "False":
        return False
    try:
        if any(ch in value for ch in ".eE"):
            return float(value)
        return int(value)
    except (ValueError, TypeError):
        return value

pairs = [{key: convert(value) for key, value in row.items()} for row in rows]
summary_path = reports / "latest_summary.json"
summary = json.loads(summary_path.read_text(encoding="utf-8")) if summary_path.exists() else {}

payload = {
    "schema_version": 1,
    "source": "Binance public market data via GitHub Actions",
    "report_csv": latest_csv.name,
    "generated_at_utc": summary.get("finished"),
    "timeframes": ["1D", "4H", "1H", "30m"],
    "summary": summary,
    "pairs": pairs,
}
Path("latest_signals.json").write_text(
    json.dumps(payload, indent=2, allow_nan=False) + "\n",
    encoding="utf-8",
)
print(f"Published latest_signals.json with {len(pairs)} pair records.")
