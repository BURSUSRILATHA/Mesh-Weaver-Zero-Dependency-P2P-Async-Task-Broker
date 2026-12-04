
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


def sort_by_duration(records):
    return sorted(
        records,
        key=lambda task: task.get("duration_seconds", 0),
        reverse=True
    )


def sort_by_name(records):
    return sorted(
        records,
        key=lambda task: task.get("task_name", "").lower()
    )


def sort_by_status(records):
    return sorted(
        records,
        key=lambda task: task.get("status", "").lower()
    )


def display_records(records):
    if not records:
        print("\nNo task records available.")
        return

    print("\n========== SORTED TASK HISTORY ==========")

    for task in records:
        print("\nTask Name:", task.get("task_name", "Unknown"))
        print("Task ID:", task.get("task_id", "Unknown"))
        print("Status:", task.get("status", "Unknown"))
        print("Duration:", task.get("duration_seconds", 0), "seconds")


def main():
    records = load_history()

    if not records:
        return

    print("\n===== TASK HISTORY SORTING =====")
    print("1. Sort by Duration (Highest First)")
    print("2. Sort by Task Name")
    print("3. Sort by Status")

    choice = input("\nEnter your choice (1-3): ").strip()

    if choice == "1":
        sorted_records = sort_by_duration(records)
        print("\nSorting by duration...")

    elif choice == "2":
        sorted_records = sort_by_name(records)
        print("\nSorting by task name...")

    elif choice == "3":
        sorted_records = sort_by_status(records)
        print("\nSorting by status...")

    else:
        print("Invalid choice! Please select 1, 2, or 3.")
        return

    display_records(sorted_records)


if __name__ == "__main__":
    main()
