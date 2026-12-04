
import json
from pathlib import Path

LOG_FILE = Path(__file__).with_name("execution_logs.json")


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


def calculate_statistics(records):
    total = len(records)

    completed = sum(
        1 for task in records
        if task.get("status") == "COMPLETED"
    )

    failed = sum(
        1 for task in records
        if task.get("status") == "FAILED"
    )

    timeout = sum(
        1 for task in records
        if task.get("status") == "TIMEOUT"
    )

    cancelled = sum(
        1 for task in records
        if task.get("status") == "CANCELLED"
    )

    interrupted = sum(
        1 for task in records
        if task.get("status") == "INTERRUPTED"
    )

    durations = [
        float(task.get("duration_seconds", 0))
        for task in records
    ]

    average_duration = (
        sum(durations) / total if total > 0 else 0
    )

    success_rate = (
        completed / total * 100 if total > 0 else 0
    )

    return {
        "total": total,
        "completed": completed,
        "failed": failed,
        "timeout": timeout,
        "cancelled": cancelled,
        "interrupted": interrupted,
        "average_duration": average_duration,
        "success_rate": success_rate
    }


def display_statistics(stats):
    print("\n========== MESHWEAVER TASK STATISTICS ==========")

    print("Total Tasks:", stats["total"])
    print("Completed Tasks:", stats["completed"])
    print("Failed Tasks:", stats["failed"])
    print("Timeout Tasks:", stats["timeout"])
    print("Cancelled Tasks:", stats["cancelled"])
    print("Interrupted Tasks:", stats["interrupted"])

    print(
        "Average Execution Duration:",
        round(stats["average_duration"], 2),
        "seconds"
    )

    print(
        "Task Success Rate:",
        round(stats["success_rate"], 2),
        "%"
    )

    print("================================================")


def main():
    records = load_history()

    if not records:
        print("No task records available for statistics.")
        return

    statistics = calculate_statistics(records)
    display_statistics(statistics)


if __name__ == "__main__":
    main()
