import socket
import sys
import time
from datetime import datetime
import Protocol as p

SERVER = (sys.argv[1] if len(sys.argv) > 1 else "127.0.0.1", 1111)
WORKER_ID = int(sys.argv[2]) if len(sys.argv) > 2 else 1
JOIN_TIMEOUT = 65
IDLE_TIMEOUT = 60
ACK_TIMEOUT = 0.2
MAX_ACK_TIMEOUT = 1.0 
MAX_ATTEMPTS = 8 

logfile = None


def log(text):
    line = datetime.now().strftime("%H:%M:%S.%f")[:-3] + " | " + text
    print(line)
    if logfile and not logfile.closed:
        logfile.write(line + "\n")
        logfile.flush()


def send_and_wait(sock, packet, expected_type, expected_task_id=None, expected_attempt=None):
    deadline = time.monotonic() + sock.gettimeout()
    sock.sendto(packet, SERVER)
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
            version, msg_type, task_id, worker_id, attempt, payload = p.decode_packet(data)
        except ValueError as e:
            log(f"DROP invalid packet from {addr}: {e}")
            continue
        

        if not validate_packet(
            addr, worker_id, task_id, attempt,
            expected_task_id, expected_attempt
        ):
            continue
        
        log(f"RECV {msg_type.name} task={task_id} worker={worker_id}")
        if msg_type == expected_type:
            return task_id, attempt, payload
        log(f"ignored {msg_type.name} (waiting for {expected_type.name})")


def receive_next_task(sock):
    deadline = time.monotonic() + IDLE_TIMEOUT
    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            log("Idle timeout.")
            return "timeout", None
        sock.settimeout(remaining)
        try:
            data, addr = sock.recvfrom(65535)
        except socket.timeout:
            log("Idle timeout.")
            return "timeout", None
        try:
            version, msg_type, task_id, worker_id, attempt, payload = (
                p.decode_packet(data)
            )
        except ValueError as e:
            log(f"DROP invalid packet from {addr}: {e}")
            continue


        if not validate_packet(addr, worker_id, task_id, attempt):
            continue
        log(f"RECV {msg_type.name} task={task_id} worker={worker_id}")

        if msg_type == p.MessageTypes.SHUTDOWN:
            log("Server requested shutdown.")
            return "shutdown", None

        if msg_type == p.MessageTypes.TASK_DISPATCH:
            return "task", (task_id, attempt, payload)
        log(f"ignored {msg_type.name}")


def validate_packet(addr, worker_id, task_id, attempt,
                    expected_task_id=None, expected_attempt=None):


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


def wait_for_ack(sock, task_id, sent_attempt, timeout):

    deadline = time.monotonic() + timeout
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
            version, msg_type, got_task, worker_id, attempt, payload = p.decode_packet(data)
        except ValueError as e:
            log(f"DROP invalid packet from {addr}: {e}")
            continue

        if not validate_packet(addr, worker_id, got_task, attempt):
            continue
        log(f"RECV {msg_type.name} task={got_task} worker={worker_id} attempt={attempt}")

        if (msg_type == p.MessageTypes.ACK_RESULT and got_task == task_id
                and attempt <= sent_attempt):
            return "ack", None
        if msg_type == p.MessageTypes.TASK_DISPATCH and got_task != task_id:
            log(f"task {got_task} arrived before the ACK for task {task_id}; "
                f"it also acknowledges task {task_id}")
            return "task", (got_task, attempt, payload)
        if msg_type == p.MessageTypes.SHUTDOWN:
            log(f"SHUTDOWN arrived before the ACK for task {task_id}; "
                f"the server is finished, so task {task_id} is complete")
            return "shutdown", None
        log(f"ignored {msg_type.name} task={got_task} attempt={attempt}")


def main():
    global logfile
    logfile = open(f"client_{WORKER_ID}.log", "w")
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.settimeout(JOIN_TIMEOUT)

    log(f"Worker {WORKER_ID} starting, server = {SERVER}")

    try:

        log("SEND WORKER_JOIN")
        join = p.create_packet(
            p.MessageTypes.WORKER_JOIN, 0, WORKER_ID, 1
        )

        reply = send_and_wait(
            sock,
            join,
            p.MessageTypes.TASK_DISPATCH
        )

        if reply is None:
            log("ERROR: JOIN timeout.")
            return 1

        task_id, attempt, payload = reply


        while True:

            try:
                num1, num2 = (
                    int(x) for x in payload.decode("ascii").split(",")
                )
            except ValueError:
                log(f"Bad TASK_DISPATCH payload: {payload!r}")
                return 1

            log(f"task {task_id}: {num1} + {num2}")
            result = num1 + num2

            result_payload = str(result).encode("ascii")
            outcome = None
            timeout = ACK_TIMEOUT

            # Attempt_Num on a TASK_RESULT counts this worker's transmissions of the result.
            # If no ACK arrives in time the result is sent again, waiting twice as long each time.
            for attempt_no in range(1, MAX_ATTEMPTS + 1):
                log(f"SEND TASK_RESULT task={task_id} attempt={attempt_no} result={result}")
                packet = p.create_packet(
                    p.MessageTypes.TASK_RESULT,
                    task_id,
                    WORKER_ID,
                    attempt_no,
                    result_payload
                )
                sock.sendto(packet, SERVER)
                outcome = wait_for_ack(sock, task_id, attempt_no, timeout)
                if outcome is not None:
                    break
                log(f"ACK timeout task={task_id} attempt={attempt_no} (waited {timeout:.2f}s)")
                timeout = min(timeout * 2, MAX_ACK_TIMEOUT)

            if outcome is None:
                log(f"ERROR: no ACK for task={task_id} after {MAX_ATTEMPTS} attempts")
                return 1

            kind, reply = outcome

            log(f"task {task_id} acknowledged.")


            if kind == "ack":
                status, reply = receive_next_task(sock)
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
        sock.close()
        if logfile and not logfile.closed:
            logfile.close()

if __name__ == "__main__":
    raise SystemExit(main())