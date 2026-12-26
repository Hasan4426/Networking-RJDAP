import threading
import socket
import sys
import time
from datetime import datetime
import Protocol as p

SERVER = (sys.argv[1] if len(sys.argv) > 1 else "127.0.0.1", 1111)
WORKER_ID = int(sys.argv[2]) if len(sys.argv) > 2 and sys.argv[2].isdigit() else 1
HEARTBEAT_INTERVAL = 1.0
JOIN_TIMEOUT = 65
JOIN_RETRY_INTERVAL = 1.0
IDLE_TIMEOUT = 300
ACK_TIMEOUT = 0.2
MAX_ACK_TIMEOUT = 1.0 
MAX_ATTEMPTS = 8 

logfile = None


def log(text):  # timestamped worker console + file logger
    line = datetime.now().strftime("%H:%M:%S.%f")[:-3] + " | " + text
    print(line)
    if logfile and not logfile.closed:
        logfile.write(line + "\n")
        logfile.flush()

def compute_task(task_id, number, iterations):  # execute task computation loop
    result = number

    for i in range(iterations):
        result += task_id

    return result
def send_message(sock, message_type, task_id, attempt_num, payload=b""):  # fragment, pack with WORKER_ID, and send UDP packet
    fragments = p.split_payload(payload)
    for fragmentation_flag, fragment_payload in fragments:
        packet = p.create_packet(message_type,task_id,WORKER_ID,attempt_num,fragment_payload,fragmentation_flag)

        sock.sendto(packet, SERVER)

        log(f"SEND {message_type.name} "
            f"task={task_id} "
            f"flag={fragmentation_flag.name} "
            f"bytes={len(packet)}"
        )

def receive_message(sock,deadline,expected_task_id=None,expected_attempt=None):  # recv, validate, and reassemble fragmented message (2s frag timeout)
    while True:
        remaining = deadline - time.monotonic()

        if remaining <= 0:
            return None

        sock.settimeout(remaining)

        try:
            data, addr = sock.recvfrom(65535)
        except socket.timeout:
            return None

        try:
            message = p.decode_packet(data)
        except ValueError as error:
            log(f"DROP invalid packet from {addr}: {error}")
            continue

        (version,msg_type,task_id,worker_id,attempt,fragmentation_flag,payload) = message

        if not validate_packet(addr,worker_id,task_id,attempt,expected_task_id,expected_attempt):
            continue

        if fragmentation_flag == p.FragmentationFlag.NOT_FRAGMENTED:
            log(f"RECV {msg_type.name} task={task_id}")
            return msg_type, task_id, attempt, payload

        try:
            first_index, total = p.get_fragment_info(payload)
        except ValueError as error:
            log(f"DROP invalid fragment: {error}")
            continue

        identity = (msg_type,task_id,worker_id,attempt)

        pieces = {first_index: payload}
        fragment_deadline = time.monotonic() + 2.0
        log( f"FRAGMENT received {first_index + 1}/{total} "
            f"for task={task_id}"
        )

        while len(pieces) < total:
            remaining = fragment_deadline - time.monotonic()

            if remaining <= 0:
                log(f"ERROR: incomplete message for task={task_id}")
                return None

            sock.settimeout(remaining)

            try:
                data, fragment_addr = sock.recvfrom(65535)
            except socket.timeout:
                return None

            try:
                fragment_message = p.decode_packet(data)
            except ValueError as error:
                log(f"DROP invalid fragment: {error}")
                continue

            (fragment_version,fragment_type,fragment_task,fragment_worker,fragment_attempt,fragment_flag,fragment_payload) = fragment_message

            fragment_identity = (fragment_type,fragment_task,fragment_worker,fragment_attempt )

            if (fragment_addr != addr or fragment_identity != identity  or fragment_flag != p.FragmentationFlag.FRAGMENTED):
                log("DROP: fragment belongs to another message")
                continue

            if not validate_packet(fragment_addr, fragment_worker,fragment_task,fragment_attempt,expected_task_id,expected_attempt):
                continue

            try:
                index, fragment_total = p.get_fragment_info(fragment_payload)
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
            payload = p.reassemble_payload(list(pieces.values()))
        except ValueError as error:
            log(f"DROP invalid fragmented message for task={task_id}: {error}")
            continue

        log(f"REASSEMBLED {msg_type.name} task={task_id}")

        return msg_type, task_id, attempt, payload

def send_and_wait(sock, message_type, task_id,attempt_num,payload, expected_type, expected_task_id=None, expected_attempt=None):  # generic send/wait helper (unused)
    deadline = time.monotonic() + sock.gettimeout()
    send_message(sock,message_type,task_id,attempt_num,payload)

    while True:
        reply = receive_message( sock,deadline,expected_task_id,expected_attempt)

        if reply is None:
            return None

        received_type, received_task, received_attempt, received_payload = reply

        if received_type == expected_type:
            return received_task, received_attempt, received_payload

        log( f"ignored {received_type.name}; "
            f"waiting for {expected_type.name}"
        )

def join_and_wait_for_task(sock):  # WORKER_JOIN retry loop (every 1s) until first TASK_DISPATCH
    deadline = time.monotonic() + JOIN_TIMEOUT
    retry = 0
    while time.monotonic() < deadline:
        retry += 1
        log(f"JOIN retry={retry}")
        send_message(sock, p.MessageTypes.WORKER_JOIN, 0, 1, b"")
        retry_deadline = min(deadline, time.monotonic() + JOIN_RETRY_INTERVAL)
        while time.monotonic() < retry_deadline:
            reply = receive_message(sock, retry_deadline)
            if reply is None:
                break
            msg_type, task_id, attempt, payload = reply
            if msg_type == p.MessageTypes.TASK_DISPATCH:
                return "task", (task_id, attempt, payload)
            if msg_type == p.MessageTypes.SHUTDOWN:
                return "shutdown", None
            log(f"ignored {msg_type.name} while waiting for first task")
    return "timeout", None


def receive_next_task(sock):  # wait for next TASK_DISPATCH or SHUTDOWN (300s idle timeout)
    deadline = time.monotonic() + IDLE_TIMEOUT
    while True:
        reply = receive_message(sock, deadline)

        if reply is None:
            log("Idle timeout.")
            return "timeout", None

        msg_type, task_id, attempt, payload = reply

        if msg_type == p.MessageTypes.SHUTDOWN:
            log("Server requested shutdown.")
            return "shutdown", None

        if msg_type == p.MessageTypes.TASK_DISPATCH:
            return "task", (task_id, attempt, payload)

        log(f"ignored {msg_type.name}")

def validate_packet(addr, worker_id, task_id, attempt,
                    expected_task_id=None, expected_attempt=None):  # verify server IP/port & WORKER_ID


    expected_ip = socket.gethostbyname(SERVER[0])
    if addr[0] != expected_ip or addr[1] != SERVER[1]:
        log(f"DROP packet from unexpected sender: {addr}")
        return False


    if worker_id != WORKER_ID:
        log(f"DROP packet for wrong worker: {worker_id}")
        return False


    if expected_task_id is not None and task_id != expected_task_id:
        log(f"DROP packet for wrong task: {task_id}")
        return False


    if expected_attempt is not None and attempt != expected_attempt:
        log(f"DROP packet for wrong attempt: {attempt}")
        return False

    return True


def wait_for_ack(sock, task_id, sent_attempt, timeout):  # wait for explicit ACK_RESULT or implicit ACK (newer task / shutdown)

    deadline = time.monotonic() + timeout
    while True:
        reply = receive_message(sock, deadline)
        if reply is None:
            return None
        msg_type, got_task, attempt, payload = reply
        log(f"RECV {msg_type.name} task={got_task} worker={WORKER_ID} attempt={attempt}")

        if (msg_type == p.MessageTypes.ACK_RESULT and got_task == task_id
                and attempt == sent_attempt):
            return "ack", None
        if msg_type == p.MessageTypes.TASK_DISPATCH and (got_task > task_id or (got_task == task_id and attempt > sent_attempt)):
            log(f"task {got_task} arrived before the ACK for task {task_id}; "
                f"it also acknowledges task {task_id}")
            return "task", (got_task, attempt, payload)
        if (msg_type == p.MessageTypes.SHUTDOWN
                and got_task == 0 and attempt == 0):
            log(f"IMPLICIT ACK: valid SHUTDOWN confirms task {task_id}; "
                "the server has finished")
            return "shutdown", None
        log(f"ignored {msg_type.name} task={got_task} attempt={attempt}")



def send_heartbeats(sock, stop):  # background heartbeat thread (every 1s)
    packet = p.create_packet(p.MessageTypes.HEARTBEAT, 0, WORKER_ID, 0)
    while not stop.wait(HEARTBEAT_INTERVAL):
        try:
            sock.sendto(packet, SERVER)
        except OSError as error:
            log(f"Heartbeat send failed: {error}")
            continue
        log(f"SEND HEARTBEAT worker={WORKER_ID}")


def main():  # worker lifecycle: heartbeat thread, join, compute, ACK exponential backoff, idle_time metric
    global logfile
    idle_time_s = 0.0
    logfile = open(f"client_{WORKER_ID}.log", "w")
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.settimeout(JOIN_TIMEOUT)

    stop = threading.Event()
    heartbeat = threading.Thread(target=send_heartbeats, args=(sock, stop))
    heartbeat.start()

    log(f"Worker {WORKER_ID} starting, server = {SERVER}")

    try:

        idle_started = time.monotonic()
        status, reply = join_and_wait_for_task(sock)
        idle_time_s += time.monotonic() - idle_started
        log(f"METRIC_SNAPSHOT worker_id={WORKER_ID} worker_idle_time_ms={idle_time_s * 1000:.3f}")
        if status == "shutdown":
            log("Worker shutting down.")
            return 0
        if status == "timeout":
            log("ERROR: JOIN timeout.")
            return 1

        task_id, attempt, payload = reply

        while True:

            try:
                number, iterations = (
                    int(x) for x in payload.decode("ascii").split(",")
                )

                if iterations < 1 or iterations > 10000:
                    raise ValueError("Invalid number of iterations")

            except (UnicodeDecodeError, ValueError):
                log(f"Bad TASK_DISPATCH payload: {payload!r}")
                return 1

            log(f"task {task_id}: starting at {number}, "
                f"adding task ID {task_id} {iterations} times")

            result = compute_task(task_id, number, iterations)

            result_payload = str(result).encode("ascii")
            outcome = None
            timeout = ACK_TIMEOUT

            # If no ACK arrives in time the result is sent again, waiting twice as long each time.
            for retry_no in range(1, MAX_ATTEMPTS + 1):  # TASK_RESULT exponential backoff retry (0.2s -> 1.0s)
                log(f"SEND TASK_RESULT task={task_id} attempt={attempt} retry={retry_no} result={result}")
                send_message(sock, p.MessageTypes.TASK_RESULT, task_id,
                             attempt, result_payload)
                outcome = wait_for_ack(sock, task_id, attempt, timeout)
                if outcome is not None:
                    break
                log(f"ACK timeout task={task_id} attempt={attempt} retry={retry_no} (waited {timeout:.2f}s)")
                timeout = min(timeout * 2, MAX_ACK_TIMEOUT)

            if outcome is None:
                log(f"ERROR: no ACK for task={task_id} after {MAX_ATTEMPTS} attempts")
                return 1

            kind, reply = outcome

            if kind == "ack":
                log(f"task {task_id} acknowledged explicitly.")
            elif kind == "task":
                log(f"IMPLICIT ACK: newer task {reply[0]} confirms task {task_id}.")
            else:
                log(f"IMPLICIT ACK: shutdown confirms task {task_id}.")


            if kind == "ack":
                idle_started = time.monotonic()
                status, reply = receive_next_task(sock)
                idle_time_s += time.monotonic() - idle_started
                log(f"METRIC_SNAPSHOT worker_id={WORKER_ID} worker_idle_time_ms={idle_time_s * 1000:.3f}")
            elif kind == "task":
                status = "task"        # the next task arrived before the ACK
            else:
                status = "shutdown"

            if status == "shutdown":
                log("Worker shutting down.")
                return 0

            elif status == "timeout":
                log("No response from server. Stopping worker.")
                return 1

            task_id, attempt, payload = reply
            
    except OSError as e:
        log(f"Network error: {e}")
        return 1

    finally:
        stop.set()
        heartbeat.join()
        log(f"METRIC worker_id={WORKER_ID} worker_idle_time_ms={idle_time_s * 1000:.3f}")
        sock.close()
        if logfile and not logfile.closed:
            logfile.close()

if __name__ == "__main__":
    raise SystemExit(main())
