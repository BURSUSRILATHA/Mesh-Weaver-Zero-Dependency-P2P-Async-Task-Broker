
import json
from pathlib import Path

STORAGE_FILE = Path(__file__).parent / "tasks.json"


def load_tasks():
    """Load saved tasks from JSON."""
    if not STORAGE_FILE.exists():
        return {}

    try:
        with open(STORAGE_FILE, "r", encoding="utf-8") as file:
            return json.load(file)
    except (json.JSONDecodeError, OSError):
        print("Warning: Could not load saved tasks.")
        return {}


def save_tasks(tasks):
    """Save all tasks to JSON."""
    with open(STORAGE_FILE, "w", encoding="utf-8") as file:
        json.dump(tasks, file, indent=4)


def save_task(task_id, task_data):
    """Save or update a task."""
    tasks = load_tasks()
    tasks[task_id] = task_data
    save_tasks(tasks)


def get_task(task_id):
    """Get a task using its ID."""
    tasks = load_tasks()
    return tasks.get(task_id)
