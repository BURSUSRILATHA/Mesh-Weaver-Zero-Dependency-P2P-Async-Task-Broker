# MeshWeaver – Zero-Dependency P2P Async Task Broker

## Weekly Internship Progress Report

### Project Overview
MeshWeaver is a Python-based Peer-to-Peer (P2P) Asynchronous Task Broker developed as part of my internship project. The main objective is to create a lightweight task-processing system that allows nodes to communicate, submit tasks, process them asynchronously, and monitor task execution.

The project uses Python's asynchronous programming features and TCP networking to manage communication and task execution without depending on external task-broker frameworks.

---

## Week 1: Project Foundation and Basic Node Communication (Days 1–7)

**Objective:** Understand the project requirements and develop the basic structure of the MeshWeaver system.

**Work Completed:**

1. **Project Environment Setup**
   - Created the MeshWeaver project folder and Python package.
   - Configured the development environment using Python and VS Code.
   - Organized the project into separate Python modules.

2. **Initial Python Modules**
   - Created the initial project files, including `__init__.py`, `config.py`, `protocol.py`, and `node.py`.
   - Organized configuration and communication-related functionality into separate modules.

3. **Node Development**
   - Developed the basic node structure.
   - Understood how individual nodes participate in a peer-to-peer system.
   - Started implementing communication between nodes.

4. **PING Message Implementation**
   - Implemented basic PING message functionality.
   - Used node identifiers to distinguish communicating nodes.
   - Tested message sending and receiving.

5. **GitHub Integration**
   - Created and configured the GitHub repository.
   - Started tracking project development using Git commits.
   - Uploaded initial project files to GitHub.

**Outcome:** Established the initial MeshWeaver project structure and implemented basic node communication using PING messages.

**Learning:** Python modules, project organization, basic networking concepts, node communication, and Git/GitHub.

---

## Week 2: Asynchronous Task Processing and Networking (Days 8–14)

**Objective:** Develop a system that can receive and process multiple tasks asynchronously.

**Work Completed:**

1. **Asynchronous Programming**
   - Introduced asynchronous programming using Python's `asyncio`.
   - Understood how asynchronous functions allow tasks to run without blocking the entire program.
   - Implemented asynchronous task-processing functionality.

2. **Task Queue Implementation**
   - Created a task queue to hold incoming tasks.
   - Implemented queue-based task management.
   - Added a background worker to process queued tasks.

3. **TCP Client-Server Communication**
   - Implemented communication between the client and server using TCP.
   - Used the local host address `127.0.0.1` and port `8888`.
   - Tested communication using separate server and client terminals.

4. **Acknowledgement System**
   - Implemented acknowledgements (ACK) for submitted tasks.
   - Added responses between the client and server.
   - Tested task request and response handling.

5. **Multiple Asynchronous Workers**
   - Implemented multiple workers to process tasks.
   - Configured three asynchronous workers.
   - Improved task-processing capability.

6. **Priority-Based Task Scheduling**
   - Implemented priority-based task scheduling.
   - Assigned priority levels to tasks.
   - Configured higher-priority tasks to be selected before lower-priority tasks.

7. **Retry and Failure Handling**
   - Implemented retry functionality for unsuccessful tasks.
   - Added handling for tasks that repeatedly fail.
   - Tested successful and unsuccessful task execution scenarios.

**Outcome:** Developed the core asynchronous task broker with TCP communication, multiple workers, priority scheduling, and retry handling.

**Learning:** Asyncio, queues, TCP networking, client-server architecture, worker management, priority scheduling, and error handling.

---

## Week 3: Reliability, Task Management, and Monitoring (Days 15–21)

**Objective:** Improve task reliability and introduce task tracking, persistence, and monitoring.

**Work Completed:**

1. **Task Timeout Management (Day 15)**
   - Implemented timeout handling for tasks.
   - Configured a two-second timeout for each execution attempt.
   - Added retry handling for tasks that exceed the allowed execution time.

2. **Unique Task Identification (Day 16)**
   - Implemented UUID-based task identification.
   - Assigned unique IDs to submitted tasks.
   - Added task status tracking.

3. **Task Cancellation (Day 17)**
   - Implemented cancellation of pending tasks.
   - Added functionality to cancel tasks waiting in the queue.
   - Prevented cancellation of tasks already being processed.

4. **Persistent Task Storage (Day 18)**
   - Implemented JSON-based task storage.
   - Stored task information so that records remain available after restarting the server.
   - Added handling for previously pending or processing tasks during server restart.

5. **Task Monitoring and Statistics (Day 19)**
   - Developed task monitoring functionality.
   - Implemented statistics for different task statuses.
   - Displayed information about completed, failed, pending, and other task states.

6. **Task Execution Logging (Day 20)**
   - Created an execution logging module.
   - Recorded task IDs, task names, start time, end time, execution status, and duration.
   - Stored execution records in JSON format.

7. **Task Execution History Viewer (Day 21)**
   - Developed a task history viewer.
   - Displayed previously executed task records.
   - Added a summary of task execution statuses.

**Outcome:** Improved the reliability and monitoring capabilities of MeshWeaver through timeout management, cancellation, persistent storage, and execution logging.

**Learning:** UUID, JSON storage, task lifecycle management, exception handling, execution monitoring, and logging.

---

## Week 4: Task History Management, Reporting, and Final Review (Days 22–30)
**Objective:** Develop additional features to search, organize, analyze, and generate reports from task execution history.

**Work Completed:**

1. **Task History Search (Day 22)**
   - Developed a task history search module.
   - Added searching by task name, task ID, and status.
   - Implemented status-based filtering to find specific task records.

2. **CSV Export (Day 23)**
   - Developed a task history export module.
   - Exported execution history into CSV format.
   - Generated a report that can be opened using spreadsheet applications.

3. **Task History Sorting (Day 24)**
   - Implemented sorting of task history records.
   - Added sorting by execution duration.
   - Added sorting by task name and task status.

4. **Task Statistics Dashboard (Day 25)**
   - Developed a statistics dashboard using Python.
   - Displayed total, completed, failed, timeout, cancelled, and interrupted tasks.
   - Calculated average execution duration and task success rate.

5. **Task History Report Generator (Day 26)**
   - Developed a report-generation module.
   - Combined task statistics and individual task execution details.
   - Generated a readable text report.
   - Saved the report as a TXT file.

## Day 27: Advanced Task History Report Filtering

### Tasks Completed
- Created `history_report_filter.py`.
- Implemented task history filtering by status.
- Implemented filtering by task name.
- Tested filtering using TIMEOUT status.
- Tested filtering using Slow Task name.
- Generated a filtered task history report.

### Result
Successfully filtered task history records and generated the filtered report.

**Status: Day 27 Completed**

---

## Day 28: System Integration and Testing

Completed end-to-end integration testing of the MeshWeaver project.

### Tests Performed
- Verified TCP client-server communication.
- Tested three asynchronous task workers.
- Verified task submission and processing.
- Tested retry and timeout handling.
- Verified pending task cancellation.
- Checked task status tracking and persistent storage.
- Tested execution history and statistics.
- Tested task history search and filtering.
- Tested sorting by duration, task name, and status.
- Verified CSV task history export.

### Result
All tested features worked successfully during integration testing.

**Status: Day 28 Completed**


---

### Day 29: Final Integration, Testing, and Bug Fixing

**Objective:** Complete final integration testing, bug fixing, documentation, and project review preparation.

### Day 29: Final Integration, Testing, and Bug Fixing

**Activities Completed:**
- Checked Python syntax using compileall.
- Tested task history statistics.
- Verified task history search functionality.
- Tested sorting by duration, task name, and status.
- Verified CSV task history export.
- Generated the task history summary report.
- Verified generated CSV and TXT report files.
- Reviewed project files and Git status.

**Result:** All performed Day 29 checks completed successfully.

**Status: Day 29 Completed**

## Day 30: Final Project Review and Completion

**Activities Completed:**
- Reviewed the complete MeshWeaver project structure.
- Verified the Python source files and project modules.
- Checked Python syntax using `python -m compileall -q meshweaver`.
- Verified task processing, monitoring, history and reporting features through previous integration tests.
- Reviewed the project README and GitHub repository.
- Confirmed that the local main branch is synchronized with origin/main.
- Prepared the project for final demonstration and review.

**Final Project Outcome:**

MeshWeaver is a Python-based, zero-dependency P2P asynchronous task broker featuring TCP communication, multiple asynchronous workers, priority-based scheduling, task retries, timeout handling, cancellation, persistent storage, execution history, statistics and report generation.

**Project Status: Day 30 – Final Review Completed**


## Overall Project Progress

- Completed Development: 30 Days
- Remaining Development: 0 Days

## Key Features Developed

- Peer-to-peer node communication
- TCP client-server architecture
- Asynchronous task processing
- Task queue management
- Multiple asynchronous workers
- Priority-based task scheduling
- Retry and timeout handling
- UUID-based task identification
- Task status tracking and cancellation
- JSON-based persistent storage
- Task monitoring and statistics
- Execution history and logging
- Task searching and filtering
- CSV export
- Task history sorting
- Statistics dashboard
- Text-based report generation

## Repository

GitHub: https://github.com/BURSUSRILATHA/Mesh-Weaver-Zero-Dependency-P2P-Async-Task-Broker

**Project Status:** Completed – 30/30 development days completed.
