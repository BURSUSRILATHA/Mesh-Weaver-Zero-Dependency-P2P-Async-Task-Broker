
import asyncio
import sys
import itertools
import json
import uuid

HOST = "127.0.0.1"
PORT = 8888

NUM_WORKERS = 3
MAX_ATTEMPTS = 3
TASK_TIMEOUT_SECONDS = 2

task_queue = asyncio.PriorityQueue()
task_counter = itertools.count()

# Stores information about every task
task_statuses = {}


async def send_response(writer, response):
    try:
        writer.write((json.dumps(response) + "\n").encode())
        await writer.drain()
    except (ConnectionError, OSError):
        print("[Node 1] Could not send response: client disconnected")


async def process_task(message, attempt):
    payload = message.get("payload", "")

    print(f"[Node 1] Processing {payload}, Attempt {attempt}")

    if "Slow Task" in payload:
        await asyncio.sleep(5)

    elif "Retry Task" in payload and attempt < 3:
        await asyncio.sleep(1)
        raise Exception("Temporary task error")

    elif "Always Fail" in payload:
        await asyncio.sleep(1)
        raise Exception("Permanent task error")

    else:
        await asyncio.sleep(1)

    return f"{payload} completed successfully"


async def task_worker(worker_id):
    print(f"[Worker {worker_id}] Worker started!")

    while True:
        priority, order, message, writer, attempt = (
            await task_queue.get()
        )

        task_id = message["task_id"]
        payload = message.get("payload", "")

        try:
            # Skip tasks cancelled while waiting in the queue
            if task_statuses[task_id]["status"] == "CANCELLED":
                print(f"[Worker {worker_id}] {task_id}: CANCELLED - Skipped")
                continue

            task_statuses[task_id]["status"] = "PROCESSING"
            task_statuses[task_id]["attempts"] = attempt

            print(f"[Worker {worker_id}] {task_id}: PROCESSING")

            result = await asyncio.wait_for(
                process_task(message, attempt),
                timeout=TASK_TIMEOUT_SECONDS
            )

            task_statuses[task_id]["status"] = "COMPLETED"
            task_statuses[task_id]["result"] = result
            task_statuses[task_id]["error"] = None

            print(f"[Worker {worker_id}] {task_id}: COMPLETED")

        except asyncio.TimeoutError:
            print(f"[Worker {worker_id}] {task_id}: TIMEOUT")

            if attempt < MAX_ATTEMPTS:
                task_statuses[task_id]["status"] = "PENDING"

                await task_queue.put((
                    priority,
                    next(task_counter),
                    message,
                    writer,
                    attempt + 1
                ))

                print(f"[Worker {worker_id}] Task requeued")
                continue

            task_statuses[task_id]["status"] = "TIMEOUT"
            task_statuses[task_id]["error"] = "Task timed out"

        except Exception as error:
            print(f"[Worker {worker_id}] {task_id}: FAILED - {error}")

            if attempt < MAX_ATTEMPTS:
                task_statuses[task_id]["status"] = "PENDING"

                await task_queue.put((
                    priority,
                    next(task_counter),
                    message,
                    writer,
                    attempt + 1
                ))

                print(f"[Worker {worker_id}] Task requeued")
                continue

            task_statuses[task_id]["status"] = "FAILED"
            task_statuses[task_id]["error"] = str(error)

        finally:
            task_queue.task_done()

        # Send final result to client
        await send_response(writer, {
            "type": "TASK_RESULT",
            "task_id": task_id,
            "status": task_statuses[task_id]["status"],
            "payload": (
                task_statuses[task_id].get("result")
                or task_statuses[task_id].get("error")
            )
        })


async def handle_client(reader, writer):
    address = writer.get_extra_info("peername")
    print(f"[Node 1] Client connected: {address}")

    try:
        while True:
            data = await reader.readline()

            if not data:
                break

            message = json.loads(data.decode())
            message_type = message.get("type")

            if message_type == "TASK":
                task_id = message.get("task_id") or str(uuid.uuid4())
                priority = message.get("priority", 3)

                if not isinstance(priority, int) or not 1 <= priority <= 5:
                    await send_response(writer, {
                        "type": "ERROR",
                        "payload": "Priority must be between 1 and 5"
                    })
                    continue

                if task_id in task_statuses:
                    await send_response(writer, {
                        "type": "ERROR",
                        "payload": "Task ID already exists"
                    })
                    continue

                task_statuses[task_id] = {
                    "task_id": task_id,
                    "payload": message.get("payload", ""),
                    "priority": priority,
                    "status": "PENDING",
                    "attempts": 0,
                    "result": None,
                    "error": None
                }

                print(f"[Node 1] New task: {task_id}")
                print("[Node 1] Status: PENDING")

                await task_queue.put((
                    priority,
                    next(task_counter),
                    message,
                    writer,
                    1
                ))

                await send_response(writer, {
                    "type": "TASK_ACCEPTED",
                    "task_id": task_id,
                    "status": "PENDING"
                })

            elif message_type == "CANCEL_TASK":
                task_id = message.get("task_id")
                task = task_statuses.get(task_id)

                if not task:
                    await send_response(writer, {
                        "type": "CANCEL_REJECTED",
                        "task_id": task_id,
                        "status": "NOT_FOUND",
                        "payload": "Task ID not found"
                    })

                elif task["status"] == "PENDING":
                    task["status"] = "CANCELLED"
                    task["error"] = "Task cancelled before processing"

                    print(f"[Node 1] Task {task_id}: CANCELLED")

                    await send_response(writer, {
                        "type": "TASK_CANCELLED",
                        "task_id": task_id,
                        "status": "CANCELLED",
                        "payload": "Task cancelled successfully"
                    })

                else:
                    await send_response(writer, {
                        "type": "CANCEL_REJECTED",
                        "task_id": task_id,
                        "status": task["status"],
                        "payload": "Task is no longer waiting in the queue"
                    })

            elif message_type == "GET_STATUS":
                task_id = message.get("task_id")
                task = task_statuses.get(task_id)

                if task:
                    await send_response(writer, {
                        "type": "STATUS_RESPONSE",
                        "task_id": task_id,
                        "status": task["status"],
                        "attempts": task["attempts"]
                    })
                else:
                    await send_response(writer, {
                        "type": "STATUS_RESPONSE",
                        "task_id": task_id,
                        "status": "NOT_FOUND",
                        "attempts": 0
                    })

    except (ConnectionError, OSError, json.JSONDecodeError) as error:
        print(f"[Node 1] Client communication error: {error}")

    finally:
        writer.close()
        await writer.wait_closed()
        print("[Node 1] Client disconnected")


async def start_server():
    workers = [
        asyncio.create_task(task_worker(i))
        for i in range(1, NUM_WORKERS + 1)
    ]

    server = await asyncio.start_server(
        handle_client,
        HOST,
        PORT
    )

    print("\n[Node 1] MeshWeaver server started!")
    print(f"[Node 1] Listening on {HOST}:{PORT}")
    print(f"[Node 1] Started {NUM_WORKERS} workers!")
    print(f"[Node 1] Maximum attempts: {MAX_ATTEMPTS}")
    print(f"[Node 1] Task timeout: {TASK_TIMEOUT_SECONDS} seconds")
    print("[Node 1] Task cancellation enabled!\n")

    async with server:
        try:
            await server.serve_forever()
        finally:
            for worker in workers:
                worker.cancel()

            await asyncio.gather(
                *workers,
                return_exceptions=True
            )


async def start_client():
    print("[Node 2] Connecting to Node 1...")

    reader, writer = await asyncio.open_connection(HOST, PORT)

    print("[Node 2] Connected successfully!\n")

    # Three slow tasks occupy the three workers.
    # The fourth task remains waiting in the queue.
    tasks = [
        ("Slow Task 1", 1),
        ("Slow Task 2", 1),
        ("Slow Task 3", 1),
        ("Task To Cancel", 5)
    ]

    task_ids = []

    # Submit tasks
    for payload, priority in tasks:
        task_id = str(uuid.uuid4())
        task_ids.append(task_id)

        message = {
            "type": "TASK",
            "task_id": task_id,
            "payload": payload,
            "priority": priority
        }

        writer.write((json.dumps(message) + "\n").encode())
        await writer.drain()

        print(f"[Node 2] Task submitted: {payload}")
        print(f"[Node 2] Task ID: {task_id}\n")

    # Request cancellation of the fourth task
    cancel_request = {
        "type": "CANCEL_TASK",
        "task_id": task_ids[3]
    }

    writer.write((json.dumps(cancel_request) + "\n").encode())
    await writer.drain()

    print("[Node 2] Cancellation request sent!")
    print(f"[Node 2] Task ID: {task_ids[3]}\n")

    # Receive task acceptances, cancellation response and results
    result_count = 0
    cancellation_received = False

    while result_count < 3 or not cancellation_received:
        data = await reader.readline()

        if not data:
            print("[Node 2] Server disconnected")
            break

        response = json.loads(data.decode())
        response_type = response["type"]

        if response_type == "TASK_ACCEPTED":
            print(
                f"[Node 2] Task accepted: "
                f"{response['task_id']} - {response['status']}"
            )

        elif response_type == "TASK_CANCELLED":
            cancellation_received = True
            print("\n[Node 2] Cancellation successful!")
            print(f"Task ID: {response['task_id']}")
            print(f"Status: {response['status']}")
            print(response["payload"])

        elif response_type == "CANCEL_REJECTED":
            cancellation_received = True
            print("\n[Node 2] Cancellation rejected!")
            print(f"Status: {response['status']}")
            print(response["payload"])

        elif response_type == "TASK_RESULT":
            result_count += 1
            print("\n[Node 2] Task result received!")
            print(f"Task ID: {response['task_id']}")
            print(f"Final Status: {response['status']}")
            print(f"Message: {response['payload']}\n")

    # Check final status of all tasks
    print("\n[Node 2] Checking final task statuses...\n")

    for task_id in task_ids:
        request = {
            "type": "GET_STATUS",
            "task_id": task_id
        }

        writer.write((json.dumps(request) + "\n").encode())
        await writer.drain()

        data = await reader.readline()

        if not data:
            print("[Node 2] Server disconnected")
            break

        response = json.loads(data.decode())

        print(f"Task ID: {response['task_id']}")
        print(f"Status: {response['status']}")
        print(f"Attempts: {response['attempts']}")
        print("-" * 40)

    print("\n[Node 2] Day 17 testing completed!")

    writer.close()
    await writer.wait_closed()


if __name__ == "__main__":
    if len(sys.argv) > 1 and sys.argv[1] == "server":
        try:
            asyncio.run(start_server())
        except KeyboardInterrupt:
            print("\n[Node 1] Server stopped.")

    elif len(sys.argv) > 1 and sys.argv[1] == "client":
        asyncio.run(start_client())

    else:
        print("Usage:")
        print("python -m meshweaver.network_node server")
        print("python -m meshweaver.network_node client")
