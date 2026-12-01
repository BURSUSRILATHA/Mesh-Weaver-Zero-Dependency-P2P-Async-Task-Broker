
import json
from pathlib import Path
from datetime import datetime

LOG_FILE = Path(__file__).with_name("execution_logs.json")

active_tasks = {}


def get_current_time():
    return datetime.now().astimezone().isoformat(timespec="seconds")


def start_task_log(task_id, task_name):
    """Record when a task starts."""

    start_time = get_current_time()

    active_tasks[task_id] = {
        "task_id": task_id,
        "task_name": task_name,
        "start_time": start_time
    }

    print(f"[LOG] Task started: {task_name}")


def finish_task_log(task_id, status):
    """Record task completion and execution duration."""

    end_time = get_current_time()

    task = active_tasks.pop(task_id, None)

    if task is None:
        print(f"[LOG] Start record not found for {task_id}")
        return

    start_time = datetime.fromisoformat(task["start_time"])
    finish_time = datetime.fromisoformat(end_time)

    duration = round(
        (finish_time - start_time).total_seconds(), 2
    )

    record = {
        "task_id": task_id,
        "task_name": task["task_name"],
        "start_time": task["start_time"],
        "end_time": end_time,
        "status": status,
        "duration_seconds": duration
    }

    try:
        if LOG_FILE.exists():
            with open(LOG_FILE, "r", encoding="utf-8") as file:
                logs = json.load(file)
        else:
            logs = []

        if not isinstance(logs, list):
            logs = []

    except (json.JSONDecodeError, OSError):
        logs = []

    logs.append(record)

    with open(LOG_FILE, "w", encoding="utf-8") as file:
        json.dump(logs, file, indent=4)

    print(f"[LOG] Task finished: {task['task_name']}")
    print(f"[LOG] Status: {status}")
    print(f"[LOG] Duration: {duration} seconds")
