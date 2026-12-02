
from meshweaver.execution_history import load_execution_history


def search_tasks(keyword="", status=""):
    """Search task history by name, ID, or status."""

    logs = load_execution_history()
    results = []

    keyword = keyword.lower().strip()
    status = status.upper().strip()

    for task in logs:
        task_name = task.get("task_name", "").lower()
        task_id = task.get("task_id", "").lower()
        task_status = task.get("status", "").upper()

        # Search by task name, ID, or status
        matches_keyword = (
            not keyword
            or keyword in task_name
            or keyword in task_id
            or keyword in task_status.lower()
        )

        # Filter by exact status when provided
        matches_status = (
            not status or task_status == status
        )

        if matches_keyword and matches_status:
            results.append(task)

    return results


def display_search_results(results):
    """Display matching task records."""

    print("\n" + "=" * 60)
    print("             MESHWEAVER TASK SEARCH")
    print("=" * 60)

    if not results:
        print("No matching tasks found!")
        return

    for number, task in enumerate(reversed(results), start=1):
        print(f"\nResult: {number}")
        print("-" * 60)
        print(f"Task Name : {task.get('task_name', 'Unknown')}")
        print(f"Task ID   : {task.get('task_id', 'Unknown')}")
        print(f"Status    : {task.get('status', 'Unknown')}")
        print(
            f"Duration  : "
            f"{task.get('duration_seconds', 0)} seconds"
        )

    print("\n" + "=" * 60)
    print(f"TOTAL MATCHING TASKS: {len(results)}")
    print("=" * 60)


if __name__ == "__main__":
    print("MESHWEAVER TASK SEARCH")

    keyword = input(
        "\nEnter task name, ID, or status (press Enter for all): "
    )

    status = input(
        "Enter exact status filter (or press Enter to skip): "
    )

    results = search_tasks(keyword, status)
    display_search_results(results)
