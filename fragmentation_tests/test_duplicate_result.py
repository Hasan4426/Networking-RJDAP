import socket
import subprocess
import sys
import threading
import time
from pathlib import Path

import Protocol as p

SERVER = ("127.0.0.1", 1111)
WORKER_COUNT = 4
TASK_COUNT = 1000
errors = []


def fake_worker(worker_id):
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.settimeout(30)

    try:
        # Register this test worker.
        join = p.create_packet(
            p.MessageTypes.WORKER_JOIN, 0, worker_id, 1, b""
        )
        sock.sendto(join, SERVER)

        while True:
            packet, address = sock.recvfrom(65535)
            message = p.decode_packet(packet)

            _, msg_type, task_id, received_worker, attempt, flag, payload = message

            if received_worker != worker_id:
                continue

            if msg_type == p.MessageTypes.SHUTDOWN:
                return

            if msg_type != p.MessageTypes.TASK_DISPATCH:
                continue

            number_1, number_2 = (
                int(value) for value in payload.decode("ascii").split(",")
            )
            result = number_1 + (task_id * number_2)

            # On task 5, worker 1 sends its old task-1 result again.
            if worker_id == 1 and task_id == 5:
                duplicate = p.create_packet(
                    p.MessageTypes.TASK_RESULT,
                    1,
                    worker_id,
                    1,
                    b"105",
                )
                sock.sendto(duplicate, SERVER)
                time.sleep(0.05)

            result_packet = p.create_packet(
                p.MessageTypes.TASK_RESULT,
                task_id,
                worker_id,
                attempt,
                str(result).encode("ascii"),
            )
            sock.sendto(result_packet, SERVER)

            # Wait for the ACK for this task.
            while True:
                ack_packet, _ = sock.recvfrom(65535)
                ack = p.decode_packet(ack_packet)

                if (
                    ack[1] == p.MessageTypes.ACK_RESULT
                    and ack[2] == task_id
                    and ack[3] == worker_id
                ):
                    break

    except Exception as error:
        errors.append(f"Worker {worker_id}: {error}")
    finally:
        sock.close()


def main():
    log_path = Path("duplicate_server_test.log")

    with log_path.open("w", encoding="utf-8") as log_file:
        server = subprocess.Popen(
            [sys.executable, "server.py"],
            stdout=log_file,
            stderr=subprocess.STDOUT,
        )

        threads = []

        try:
            time.sleep(1)

            if server.poll() is not None:
                raise RuntimeError(
                    "Server exited early. Check duplicate_server_test.log"
                )

            for worker_id in range(1, WORKER_COUNT + 1):
                thread = threading.Thread(
                    target=fake_worker,
                    args=(worker_id,),
                )
                threads.append(thread)
                thread.start()

            server.wait(timeout=90)

            for thread in threads:
                thread.join(timeout=10)

        except Exception:
            server.kill()
            raise
        finally:
            if server.poll() is None:
                server.kill()

    log_text = log_path.read_text(encoding="utf-8")

    print("Duplicate-result test finished.")
    print("Server exit code:", server.returncode)
    print("Duplicate detected:", "DUPLICATE: task 1 is already complete" in log_text)
    print("All 1000 tasks completed:", "Completed 1000/1000 tasks" in log_text)

    for worker_id in range(1, WORKER_COUNT + 1):
        expected = f"Worker {worker_id} completed 250 tasks"
        print(expected + ":", expected in log_text)

    if errors:
        print("Worker errors:", errors)

    passed = (
        server.returncode == 0
        and "DUPLICATE: task 1 is already complete" in log_text
        and "Completed 1000/1000 tasks" in log_text
        and all(
            f"Worker {worker_id} completed 250 tasks" in log_text
            for worker_id in range(1, WORKER_COUNT + 1)
        )
        and not errors
    )

    print("\nRESULT:", "PASS" if passed else "FAIL")
    print("Full server log:", log_path)


if __name__ == "__main__":
    main()