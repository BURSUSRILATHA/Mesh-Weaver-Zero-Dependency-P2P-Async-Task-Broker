
import json
import csv
from pathlib import Path

LOG_FILE = Path(__file__).with_name("execution_logs.json")
REPORT_FILE = Path(__file__).with_name("task_history_report.csv")


def export_task_history():
    if not LOG_FILE.exists():
        print("No execution history found!")
        return

    try:
        with open(LOG_FILE, "r", encoding="utf-8") as file:
            records = json.load(file)

        if not isinstance(records, list) or not records:
            print("No task records available!")
            return

        fields = [
            "task_id",
            "task_name",
            "start_time",
            "end_time",
            "status",
            "duration_seconds"
        ]

        with open(REPORT_FILE, "w", newline="", encoding="utf-8") as file:
            writer = csv.DictWriter(file, fieldnames=fields)
            writer.writeheader()
            writer.writerows(records)

        print("Task history exported successfully!")
        print(f"Report saved at: {REPORT_FILE}")

    except (json.JSONDecodeError, OSError, csv.Error) as error:
        print(f"Export failed: {error}")


if __name__ == "__main__":
    export_task_history()
