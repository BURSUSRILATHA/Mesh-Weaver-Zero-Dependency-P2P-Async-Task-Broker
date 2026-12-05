
from pathlib import Path
from meshweaver.history_report import load_history, generate_report

FILTERED_REPORT_FILE = Path(__file__).with_name(
    "filtered_task_history_report.txt"
)


def filter_tasks(records, status_filter, name_filter):
    filtered_records = []

    for task in records:
        status = task.get("status", "").upper()
        name = task.get("task_name", "").lower()

        status_matches = (
            not status_filter or status == status_filter
        )

        name_matches = (
            not name_filter or name_filter in name
        )

        if status_matches and name_matches:
            filtered_records.append(task)

    return filtered_records


def main():
    records = load_history()

    if not records:
        print("No task history available!")
        return

    print("\n===== TASK HISTORY REPORT FILTER =====")

    status_filter = input(
        "Enter status (COMPLETED/FAILED/TIMEOUT or Enter to skip): "
    ).strip().upper()

    name_filter = input(
        "Enter task name or Enter to skip: "
    ).strip().lower()

    filtered_records = filter_tasks(
        records, status_filter, name_filter
    )

    if not filtered_records:
        print("No matching tasks found!")
        return

    report = generate_report(filtered_records)

    try:
        FILTERED_REPORT_FILE.write_text(
            report, encoding="utf-8"
        )

        print("\nFiltered report generated successfully!")
        print("Matching Tasks:", len(filtered_records))
        print("Report saved at:", FILTERED_REPORT_FILE)
        print("\n", report)

    except OSError as error:
        print("Error saving report:", error)


if __name__ == "__main__":
    main()
