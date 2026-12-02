
import json
from pathlib import Path
from collections import Counter

# Location of saved execution logs
LOG_FILE = Path(__file__).with_name("execution_logs.json")


def load_execution_history():
    """Load previously saved task execution records."""

    if not LOG_FILE.exists():
        print("[History] No execution log file found!")
        return []

    try:
        with open(LOG_FILE, "r", encoding="utf-8") as file:
            logs = json.load(file)

        if not isinstance(logs, list):
            print("[History] Invalid log file format!")
            return []

        return logs

    except (json.JSONDecodeError, OSError) as error:
        print(f"[History] Error loading logs: {error}")
        return []


def display_execution_history():
    """Display all previously executed tasks."""

    logs = load_execution_history()

    print("\n" + "=" * 65)
    print("             MESHWEAVER TASK EXECUTION HISTORY")
    print("=" * 65)

    if not logs:
        print("No execution history available.")
        return

    # Display latest task first
    for number, task in enumerate(reversed(logs), start=1):
        print(f"\nTask Record: {number}")
        print("-" * 65)
        print(f"Task Name  : {task.get('task_name', 'Unknown')}")
        print(f"Task ID    : {task.get('task_id', 'Unknown')}")
        print(f"Start Time : {task.get('start_time', 'Unknown')}")
        print(f"End Time   : {task.get('end_time', 'Unknown')}")
        print(f"Status     : {task.get('status', 'Unknown')}")
        print(
            f"Duration   : "
            f"{task.get('duration_seconds', 0)} seconds"
        )

    print("\n" + "=" * 65)
    print(f"TOTAL EXECUTED TASKS: {len(logs)}")
    print("=" * 65)


def display_history_summary():
    """Display a summary of task execution statuses."""

    logs = load_execution_history()

    if not logs:
        print("[History] No task records available.")
        return

    status_counts = Counter(
        task.get("status", "UNKNOWN") for task in logs
    )

    print("\n" + "=" * 45)
    print("       EXECUTION HISTORY SUMMARY")
    print("=" * 45)
    print(f"Total Records : {len(logs)}")

    for status, count in sorted(status_counts.items()):
        print(f"{status:<15}: {count}")

    print("=" * 45)


if __name__ == "__main__":
    display_execution_history()
    display_history_summary()
