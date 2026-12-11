import socket
import sys
import time
from datetime import datetime
import Protocol as p

SERVER = (sys.argv[1] if len(sys.argv) > 1 else "127.0.0.1", 1111)
WORKER_ID = int(sys.argv[2]) if len(sys.argv) > 2 else 1
JOIN_TIMEOUT = 65
IDLE_TIMEOUT = 60
ACK_TIMEOUT = 10

logfile = None


def log(text):
    line = datetime.now().strftime("%H:%M:%S.%f")[:-3] + " | " + text
    print(line)
    if logfile and not logfile.closed:
        logfile.write(line + "\n")
        logfile.flush()

def send_message(sock, message_type, task_id, attempt_num, payload=b""):
    fragments = p.split_payload(payload)
    for fragmentation_flag, fragment_payload in fragments:
        packet = p.create_packet(message_type,task_id,WORKER_ID,attempt_num,fragment_payload,fragmentation_flag)

        sock.sendto(packet, SERVER)

        log(f"SEND {message_type.name} "
            f"task={task_id} "
            f"flag={fragmentation_flag.name} "
            f"bytes={len(packet)}"
        )

def receive_message(sock,deadline,expected_task_id=None,expected_attempt=None):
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

        log( f"FRAGMENT received {first_index + 1}/{total} "
            f"for task={task_id}"
        )

        while len(pieces) < total:
            remaining = deadline - time.monotonic()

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

        payload = p.reassemble_payload(list(pieces.values()))

        log(f"REASSEMBLED {msg_type.name} task={task_id}")

        return msg_type, task_id, attempt, payload

def send_and_wait(sock, message_type, task_id,attempt_num,payload, expected_type, expected_task_id=None, expected_attempt=None):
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

def receive_next_task(sock):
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

def validate_packet(addr, worker_id, task_id, attempt,expected_task_id=None, expected_attempt=None):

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


def main():
    global logfile
    logfile = open(f"client_{WORKER_ID}.log", "w")
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.settimeout(JOIN_TIMEOUT)

    log(f"Worker {WORKER_ID} starting, server = {SERVER}")

    try:

        log("SEND WORKER_JOIN")
        reply = send_and_wait(sock,p.MessageTypes.WORKER_JOIN,0,1,b"",p.MessageTypes.TASK_DISPATCH)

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

            log(f"SEND TASK_RESULT task={task_id} attempt={attempt} result={result}")

            sock.settimeout(ACK_TIMEOUT)

            reply = send_and_wait(sock,p.MessageTypes.TASK_RESULT,task_id,attempt,str(result).encode("ascii"),p.MessageTypes.ACK_RESULT,expected_task_id=task_id,
                                  expected_attempt=attempt)

            if reply is None:
                log(f"ERROR: ACK timeout task={task_id} attempt={attempt}")
                return 1

            log(f"task {task_id} acknowledged.")


            status, reply = receive_next_task(sock)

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
