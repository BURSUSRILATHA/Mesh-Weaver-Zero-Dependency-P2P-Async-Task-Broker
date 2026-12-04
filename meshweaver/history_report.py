import json
from pathlib import Path
from datetime import datetime

LOG_FILE = Path(__file__).with_name("execution_logs.json")
REPORT_FILE = Path(__file__).with_name("task_history_summary.txt")


def load_history():
    if not LOG_FILE.exists():
        print("No execution history found!")
        return []

    try:
        with open(LOG_FILE, "r") as file:
            records = json.load(file)

        if not isinstance(records, list):
            print("Invalid history format!")
            return []

        return records

    except (json.JSONDecodeError, OSError) as error:
        print("Error loading history:", error)
        return []


def generate_report(records):
    total = len(records)

    completed = sum(1 for task in records if task.get("status") == "COMPLETED")
    failed = sum(1 for task in records if task.get("status") == "FAILED")
    timeout = sum(1 for task in records if task.get("status") == "TIMEOUT")

    average_duration = (
        sum(float(task.get("duration_seconds", 0)) for task in records) / total
        if total else 0
    )

    success_rate = completed / total * 100 if total else 0

    report = [
        "==========================================",
        "       MESHWEAVER TASK HISTORY REPORT",
        "==========================================",
        "Generated On: " + datetime.now().strftime("%d-%m-%Y %H:%M:%S"),
        "",
        "TASK STATISTICS",
        "------------------------------------------",
        f"Total Tasks: {total}",
        f"Completed Tasks: {completed}",
        f"Failed Tasks: {failed}",
        f"Timeout Tasks: {timeout}",
        f"Average Duration: {average_duration:.2f} seconds",
        f"Success Rate: {success_rate:.2f}%",
        "",
        "TASK EXECUTION DETAILS",
        "------------------------------------------"
    ]

    if not records:
        report.append("No task records available.")
    else:
        for index, task in enumerate(records, start=1):
            report.extend([
                f"Task {index}: {task.get('task_name', 'Unknown')}",
                f"Task ID: {task.get('task_id', 'Unknown')}",
                f"Status: {task.get('status', 'Unknown')}",
                f"Duration: {task.get('duration_seconds', 0)} seconds",
                "------------------------------------------"
            ])

    return "\n".join(report)


def main():
    records = load_history()
    report = generate_report(records)

    try:
        REPORT_FILE.write_text(report, encoding="utf-8")
        print("Task history report generated successfully!")
        print("Report saved at:", REPORT_FILE)
        print("\n", report)

    except OSError as error:
        print("Error saving report:", error)


if __name__ == "__main__":
    main()