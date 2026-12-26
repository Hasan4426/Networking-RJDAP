import os
import socket
import time
from datetime import datetime

from Protocol import (MessageTypes, FragmentationFlag, create_packet, decode_packet, split_payload, get_fragment_info, reassemble_payload)


SERVER_ADDRESS = ("127.0.0.1", 1111)
HEARTBEAT_TIMEOUT = 3.0
JOIN_TIMEOUT = 60
RESULT_TIMEOUT = 0.5
LINGER_TIME = 8
ACK_DELAY_SECONDS = float(os.environ.get("ACK_DELAY_SECONDS", "0.0"))
ACK_DROP_COUNT = int(os.environ.get("ACK_DROP_COUNT", "0"))
DROP_ACK_HOLD_SECONDS = float(os.environ.get("DROP_ACK_HOLD_SECONDS", "0.30"))
ack_attempt_count = 0
SHUTDOWN_SEND_COUNT = 3
SHUTDOWN_RETRY_INTERVAL = 0.15
WORKER_COUNT = 4
TASK_COUNT = 1000
MAX_TASK_ATTEMPTS = 8



def log(message):  # timestamped server logger
    timestamp = datetime.now().astimezone().isoformat(timespec="milliseconds")
    print(f"[{timestamp}] {message}", flush=True)


def receive_packet(server, deadline, workers=None, last_seen=None, suspected=None):  # recv UDP, heartbeat timeout (3s), suspected workers, resume, drop corrupt
    while True:
        now = time.monotonic()
        if last_seen is not None:
            for worker_id, seen in last_seen.items():
                if now - seen >= HEARTBEAT_TIMEOUT and worker_id not in suspected:
                    suspected.add(worker_id)
                    log(f"HEARTBEAT TIMEOUT worker={worker_id}")
        remaining = deadline - now
        if remaining <= 0:
            raise TimeoutError("No expected message arrived before the deadline")
        server.settimeout(min(remaining, 0.25) if last_seen is not None else remaining)

        try:
            packet, address = server.recvfrom(65535)
        except socket.timeout:
            if last_seen is None:
                raise
            continue
        except ConnectionResetError:
            continue
        log(f"RECEIVE from={address} bytes={len(packet)}")
        try:
            message = decode_packet(packet)
        except ValueError as error:
            log(f"DROP invalid packet: {error}")
            continue

        version, message_type, task_id, worker_id, attempt_num, fragmentation_flag, payload = message
        log(f"DECODE type={message_type.name} task={task_id} "
            f"worker={worker_id} attempt={attempt_num} payload={payload!r}")
        if message_type == MessageTypes.HEARTBEAT:
            if workers is not None and workers.get(worker_id) == address and (task_id, attempt_num, payload) == (0, 0, b""):
                last_seen[worker_id] = time.monotonic()
                if worker_id in suspected:
                    suspected.remove(worker_id)
                    log(f"HEARTBEAT RESUMED worker={worker_id}")
            continue
        return message, address


def receive_message(server, deadline, workers=None, last_seen=None, suspected=None):  # receive normal or reassemble fragmented message
    while True:
        message, address = receive_packet(server, deadline, workers, last_seen, suspected)
        (version, message_type, task_id, worker_id, attempt_num,fragmentation_flag, payload )= message
        if fragmentation_flag == FragmentationFlag.NOT_FRAGMENTED:
            return message, address

        try:
            first_index,total=get_fragment_info(payload)
        except ValueError as error:
            log(f"DROP invalid fragment: {error}")
            continue

        identity = (message_type,task_id,worker_id,attempt_num)

        pieces={first_index:payload}

        log(f"FRAGMENT received {first_index + 1}/{total} "
            f"for task={task_id}"
        )

        while len(pieces) < total:
            fragment_message, fragment_address = receive_packet(
                server, deadline, workers, last_seen, suspected
            )

            (fragment_version,fragment_type,fragment_task,fragment_worker,fragment_attempt,fragment_flag,fragment_payload) = fragment_message
            fragment_identity = ( fragment_type,fragment_task,fragment_worker,fragment_attempt)

            if ( fragment_address != address or fragment_identity != identity or fragment_flag != FragmentationFlag.FRAGMENTED):
                log("DROP: fragment belongs to another message")
                continue

            try:
                index, fragment_total= get_fragment_info(fragment_payload)
            except ValueError as error:
                log(f"DROP invalid fragment: {error}")
                continue

            if fragment_total != total:
                log("DROP: inconsistent fragment count")
                continue

            if index in pieces:
                if pieces[index] != fragment_payload:
                    log("DROP: conflicting duplicate fragment")
                continue

            pieces[index] = fragment_payload

            log(f"FRAGMENT received {index + 1}/{total} "
                f"for task={task_id}"
            )

        try:
            payload = reassemble_payload(list(pieces.values()))
        except ValueError as error:
            log(f"DROP invalid fragmented message for task={task_id}: {error}")
            continue

        log(f"REASSEMBLED type={message_type.name} "
            f"task={task_id} payload={payload!r}"
        )

        complete_message = (version,message_type,task_id,worker_id,attempt_num,fragmentation_flag,payload)

        return complete_message, address

def send_message(server, address, message_type, task_id, worker_id,attempt_num, payload=b""):  # fragment, pack, and send UDP packet

    fragments = split_payload(payload)
    for fragmentation_flag, fragment_payload in fragments:
        packet = create_packet(message_type, task_id, worker_id, attempt_num, fragment_payload,fragmentation_flag)
        server.sendto(packet, address)
        log(f"SEND to={address} type={message_type.name} task={task_id} "
            f"worker={worker_id} attempt={attempt_num} bytes={len(packet)} "
            f"payload={payload!r}")



def send_ack(server, address, task_id, worker_id, attempt_num):  # send ACK_RESULT (with optional test delay/drop injection)
    """Send ACK_RESULT, optionally injecting loss/delay for reliability tests."""
    global ack_attempt_count
    ack_attempt_count += 1

    if ack_attempt_count <= ACK_DROP_COUNT:
        log(f"TEST: intentionally dropped ACK_RESULT task={task_id} "
            f"worker={worker_id} attempt={attempt_num}")
        print(f"EVENT ack_dropped task={task_id}", flush=True)
        # Allow the worker's ACK timer to expire and trigger a result retry.
        time.sleep(DROP_ACK_HOLD_SECONDS)
        return

    if ACK_DELAY_SECONDS > 0:
        log(f"TEST: delaying ACK_RESULT task={task_id} by "
            f"{ACK_DELAY_SECONDS * 1000:.0f} ms")
        time.sleep(ACK_DELAY_SECONDS)

    send_message(server, address, MessageTypes.ACK_RESULT,
                 task_id, worker_id, attempt_num)


def select_worker(worker_ids, suspected, start_index, previous_worker=None):  # round-robin worker selection (skips suspected & previous_worker)
    for offset in range(len(worker_ids)):
        worker_id = worker_ids[(start_index + offset) % len(worker_ids)]
        if worker_id not in suspected and worker_id != previous_worker:
            return worker_id
    return None

def compute_task(task_id, number, iterations):  # compute expected task result for verification
    result = number

    for i in range(iterations):
        result += task_id

    return result

def main():  # server lifecycle: join, 1000-task dispatch, timeout reassignment, dedup, shutdown linger

    if not hasattr(MessageTypes, "SHUTDOWN"):
        log("ERROR: add SHUTDOWN = 6 to MessageTypes in Protocol.py before running")
        return 1

    try:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as server:
            server.bind(SERVER_ADDRESS)
            log(f"Server listening on {SERVER_ADDRESS}; waiting for {WORKER_COUNT} workers")

            workers = {}
            last_seen = {}
            suspected = set()
            deadline = time.monotonic() + JOIN_TIMEOUT
            while len(workers) < WORKER_COUNT:
                message, address = receive_message(server, deadline, workers, last_seen, suspected)
                version, message_type, task_id, worker_id, attempt_num, fragmentation_flag, payload = message
                if (message_type != MessageTypes.WORKER_JOIN or task_id != 0
                        or worker_id <= 0 or payload != b""):
                    log("DROP: expected a valid WORKER_JOIN")
                    continue
                if worker_id in workers:
                    if workers[worker_id] == address:
                        log(f"JOIN RETRY: worker {worker_id} already registered")
                    else:
                        log(f"DROP: worker ID {worker_id} is already registered to another address")
                    continue
                if address in workers.values():
                    log(f"DROP: address {address} is already registered")
                    continue
                workers[worker_id] = address
                last_seen[worker_id] = time.monotonic()
                log(f"Registered worker {worker_id} at {address} "
                    f"({len(workers)}/{WORKER_COUNT})")

            worker_ids = sorted(workers)
            completed_tasks = set()
            tasks_per_worker = {worker_id: 0 for worker_id in worker_ids}
            duplicate_results_dropped = 0
            reassigned_task_count = 0
            assignment_history = {}
            started = time.monotonic()

            for task_id in range(1, TASK_COUNT + 1):
                number = 100
                iterations = 5

                expected_result = compute_task(task_id, number, iterations)
                task_payload = f"{number},{iterations}".encode("ascii")

                assignment_history[task_id] = {}
                previous_worker = None
                start_index = (task_id - 1) % len(worker_ids)

                for attempt_num in range(1, MAX_TASK_ATTEMPTS + 1):  # timeout-based task reassignment loop (max 8 attempts)
                    worker_id = select_worker(worker_ids, suspected, start_index, previous_worker)
                    if worker_id is None:
                        log(f"ERROR: No available alternative for task {task_id}")
                        return 1

                    worker_address = workers[worker_id]
                    assignment_history[task_id][attempt_num] = worker_id
                    if attempt_num == 2:
                        reassigned_task_count += 1
                    if previous_worker is not None:
                        log(f"REASSIGN: Task {task_id} from worker {previous_worker} "
                            f"to worker {worker_id} attempt={attempt_num}")

                    send_message(server, worker_address, MessageTypes.TASK_DISPATCH,
                                 task_id, worker_id, attempt_num, task_payload)
                    deadline = time.monotonic() + RESULT_TIMEOUT
                    while True:
                        try:
                            message, address = receive_message(server, deadline, workers, last_seen, suspected)
                        except (TimeoutError, socket.timeout):
                            log(f"TIMEOUT: Task {task_id} worker={worker_id} attempt={attempt_num}")
                            previous_worker = worker_id
                            start_index = (worker_ids.index(worker_id) + 1) % len(worker_ids)
                            break
                        (version, message_type, received_task_id, received_worker_id,
                         received_attempt, fragmentation_flag, payload) = message
                        if (message_type == MessageTypes.WORKER_JOIN
                                and workers.get(received_worker_id) == address
                                and received_task_id == 0 and payload == b""):
                            log(f"JOIN RETRY: worker {received_worker_id} already registered")
                            continue
                        if (workers.get(received_worker_id) != address or
                                assignment_history.get(received_task_id, {}).get(received_attempt) != received_worker_id):
                            log("DROP: unknown assignment or sender")
                            continue
                        if (message_type == MessageTypes.TASK_RESULT
                                and received_task_id in completed_tasks
                                and workers.get(received_worker_id) == address):  # duplicate result suppression (exactly-once) & re-ACK
                            duplicate_results_dropped += 1
                            print(f"EVENT duplicate task={received_task_id}", flush=True)
                            log(f"DUPLICATE: task {received_task_id} is already complete; "
                                f"re-sending ACK_RESULT (attempt {received_attempt})")
                            send_ack(server, address, received_task_id,
                                     received_worker_id, received_attempt)
                            continue
                        if (message_type == MessageTypes.TASK_RESULT and received_task_id == task_id
                                and received_attempt < attempt_num):  # late result from old attempt after reassignment
                            log(f"LATE RESULT: task={task_id} worker={received_worker_id} attempt={received_attempt}")
                            send_ack(server, address, task_id,
                                     received_worker_id, received_attempt)
                            continue
                        if address != worker_address or received_worker_id != worker_id:
                            log("DROP: result is not from the assigned worker")
                            continue
                        if message_type != MessageTypes.TASK_RESULT:
                            log("DROP: expected TASK_RESULT")
                            continue
                        if received_task_id != task_id or received_attempt != attempt_num:
                            log("DROP: wrong task ID or attempt number")
                            continue
                        try:
                            result = int(payload.decode("ascii"))
                        except (UnicodeDecodeError, ValueError):
                            log("DROP: result must be an ASCII integer")
                            continue
                        if result != expected_result:
                            log(f"DROP: incorrect result {result}; expected {expected_result}")
                            continue

                        completed_tasks.add(task_id)
                        print(f"EVENT accepted task={task_id}", flush=True)
                        tasks_per_worker[worker_id] += 1
                        log(f"Task {task_id} completed: start={number}, "
                            f"task_id={task_id}, iterations={iterations}, result={result}")
                        send_ack(server, worker_address, task_id,
                                 worker_id, received_attempt)
                        break


                    if task_id in completed_tasks:
                        break
                else:
                    log(f"ERROR: Task {task_id} failed after {MAX_TASK_ATTEMPTS} attempts")
                    return 1

            elapsed = time.monotonic() - started
            for shutdown_try in range(1, SHUTDOWN_SEND_COUNT + 1):
                if shutdown_try > 1:
                    time.sleep(SHUTDOWN_RETRY_INTERVAL)
                for worker_id, worker_address in workers.items():
                    try:
                        send_message(server, worker_address, MessageTypes.SHUTDOWN,
                                     0, worker_id, 0)
                    except OSError as error:
                        log(f"SHUTDOWN send failed worker={worker_id}: {error}")
            log(f"Completed {len(completed_tasks)}/{TASK_COUNT} tasks in {elapsed:.3f} seconds")
            for worker_id, count in tasks_per_worker.items():
                log(f"Worker {worker_id} completed {count} tasks")
            linger_deadline = time.monotonic() + LINGER_TIME  # 8s shutdown linger window to re-ACK stragglers
            while True:
                try:
                    message, address = receive_message(server, linger_deadline)
                except (TimeoutError, socket.timeout):
                    break
                (version, message_type, received_task_id, received_worker_id,
                 received_attempt, fragmentation_flag, payload) = message
                if (message_type == MessageTypes.TASK_RESULT
                        and received_task_id in completed_tasks
                        and workers.get(received_worker_id) == address
                        and assignment_history[received_task_id].get(received_attempt) == received_worker_id):
                    duplicate_results_dropped += 1
                    print(f"EVENT duplicate task={received_task_id}", flush=True)
                    log(f"DUPLICATE: task {received_task_id} is already complete; "
                        f"re-sending ACK_RESULT and SHUTDOWN (attempt {received_attempt})")
                    send_ack(server, address, received_task_id,
                             received_worker_id, received_attempt)
                    send_message(server, address, MessageTypes.SHUTDOWN,
                                 0, received_worker_id, 0)

            log(f"reassigned_task_count={reassigned_task_count}")
            log(f"Duplicate results dropped: {duplicate_results_dropped}")
            log("Exchange complete; server closing")
        return 0

    except TimeoutError:
        log("ERROR: timed out waiting for workers or a valid result")
        return 1
    except OSError as error:
        log(f"ERROR: socket operation failed: {error}")
        return 1
    except KeyboardInterrupt:
        log("Server stopped by user")
        return 130


if __name__ == "__main__":
    raise SystemExit(main())
