from __future__ import annotations

import argparse
import csv
import os
import re
import subprocess
import sys
import time
from collections import Counter
from datetime import datetime
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent
RESULTS_DIR = BASE_DIR / "ack_experiment_results"
SERVER_FILE = BASE_DIR / "server.py"
WORKER_FILE = BASE_DIR / "worker.py"
SERVER_HOST = "127.0.0.1"
WORKER_COUNT = 4
TASK_COUNT = 1000
MAX_DELAYED_ACK_RETRIES = 0  # retries tolerated in a delayed-ACK run
# server.py must print one of these lines (with the real task ID) for each event.
ACCEPTED_PATTERN = r"EVENT accepted task=(\d+)"
ACK_DROPPED_PATTERN = r"EVENT ack_dropped task=(\d+)"
DUPLICATE_PATTERN = r"EVENT duplicate task=(\d+)"
RUN_TIMEOUT_SECONDS = 900
SERVER_READY_TIMEOUT_SECONDS = 20
WORKER_SHUTDOWN_GRACE_SECONDS = 20


def require_files() -> None:
    required = [BASE_DIR / "Protocol.py", SERVER_FILE, WORKER_FILE]
    missing = [path.name for path in required if not path.is_file()]
    if missing:
        print("Missing required files beside run_experiments.py:")
        for name in missing:
            print(f"  - {name}")
        raise SystemExit(1)


def wait_until_server_ready(server: subprocess.Popen, server_log: Path) -> bool:
    deadline = time.monotonic() + SERVER_READY_TIMEOUT_SECONDS
    while time.monotonic() < deadline:
        if server.poll() is not None:
            return False
        try:
            if "Server listening on" in server_log.read_text(
                encoding="utf-8", errors="replace"
            ):
                return True
        except OSError:
            pass
        time.sleep(0.1)
    return False


def terminate_process(process: subprocess.Popen | None) -> None:
    if process is None or process.poll() is not None:
        return
    process.terminate()
    try:
        process.wait(timeout=5)
    except subprocess.TimeoutExpired:
        process.kill()
        process.wait(timeout=5)


def count_matches(pattern: str, texts: list[str]) -> int:
    return sum(len(re.findall(pattern, text)) for text in texts)


def extract_metrics(server_text: str, worker_texts: list[str]) -> dict[str, str]:
    completed = re.findall(r"Completed\s+(\d+)/(\d+)\s+tasks", server_text)
    duplicates = re.findall(r"Duplicate results dropped:\s*(\d+)", server_text)
    elapsed = re.findall(
        r"Completed\s+\d+/\d+\s+tasks\s+in\s+([0-9.]+)\s+seconds", server_text
    )
    ack_timeouts = count_matches(r"ACK timeout task=", worker_texts)
    worker_errors = count_matches(
        r"ERROR:|Network error:|No response from server", worker_texts
    )
    implicit_acks = count_matches(r"IMPLICIT ACK:", worker_texts)
    explicit_acks = count_matches(r"acknowledged explicitly", worker_texts)
    return {
        "tasks_completed": f"{completed[-1][0]}/{completed[-1][1]}" if completed else "not found",
        "duplicate_results_suppressed": duplicates[-1] if duplicates else "not found",
        "elapsed_seconds": elapsed[-1] if elapsed else "not found",
        "worker_ack_timeouts_and_retries": str(ack_timeouts),
        "explicit_acknowledgements": str(explicit_acks),
        "implicit_acknowledgements": str(implicit_acks),
        "worker_errors": str(worker_errors),
    }


def check_exactly_once(server_text: str) -> str:
    accepted = Counter(re.findall(ACCEPTED_PATTERN, server_text))
    if not accepted:
        return "NOT VERIFIED - no 'EVENT accepted' lines in server.log"
    repeated = sum(1 for count in accepted.values() if count > 1)
    if repeated or len(accepted) != TASK_COUNT:
        return f"FAIL - {len(accepted)}/{TASK_COUNT} unique tasks, {repeated} counted twice or more"
    return "PASS"


def check_dropped_ack(server_text: str, worker_texts: list[str]) -> str:
    dropped = set(re.findall(ACK_DROPPED_PATTERN, server_text))
    if not dropped:
        return "NOT VERIFIED - no 'EVENT ack_dropped' line in server.log"
    duplicates = set(re.findall(DUPLICATE_PATTERN, server_text))
    retried = {
        task
        for text in worker_texts
        for task in re.findall(r"ACK timeout task=(\d+)", text)
    }
    problems = []
    if dropped - retried:
        problems.append(f"no worker retry for task(s) {sorted(dropped - retried)}")
    if dropped - duplicates:
        problems.append(f"no duplicate suppressed for task(s) {sorted(dropped - duplicates)}")
    return "FAIL - " + "; ".join(problems) if problems else "PASS"


def write_csv(path: Path, results: list[tuple[str, bool, dict[str, str]]]) -> None:
    fields = ["run"]
    for _, _, metrics in results:
        fields += [key for key in metrics if key not in fields]
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fields, restval="")
        writer.writeheader()
        for name, _, metrics in results:
            writer.writerow({"run": name, **metrics})


def run_one(label: str, ack_delay: float, ack_drop_count: int) -> tuple[bool, dict[str, str]]:
    run_dir = RESULTS_DIR / label
    run_dir.mkdir(parents=True, exist_ok=True)
    server_log = run_dir / "server.log"
    worker_logs = [run_dir / f"worker_{worker_id}.log" for worker_id in range(1, WORKER_COUNT + 1)]

    print(
        f"\n{'=' * 72}\n{label}\n"
        f"ACK delay: {ack_delay * 1000:.0f} ms | ACKs to drop: {ack_drop_count}\n"
        f"Logs: {run_dir}\n{'=' * 72}",
        flush=True,
    )

    server_env = os.environ.copy()
    server_env["ACK_DELAY_SECONDS"] = str(ack_delay)
    server_env["ACK_DROP_COUNT"] = str(ack_drop_count)
    server_env["DROP_ACK_HOLD_SECONDS"] = "0.30"

    worker_processes: list[subprocess.Popen] = []
    worker_handles = []
    server_handle = server_log.open("w", encoding="utf-8")
    server = subprocess.Popen(
        [sys.executable, "-u", str(SERVER_FILE)],
        cwd=BASE_DIR,
        env=server_env,
        stdout=server_handle,
        stderr=subprocess.STDOUT,
    )

    try:
        if not wait_until_server_ready(server, server_log):
            print("ERROR: updated_server.py did not become ready. Check server.log.")
            return False, {"status": "SERVER FAILED TO START"}

        for worker_id, log_path in enumerate(worker_logs, start=1):
            handle = log_path.open("w", encoding="utf-8")
            worker_handles.append(handle)
            worker_processes.append(
                subprocess.Popen(
                    [sys.executable, "-u", str(WORKER_FILE), SERVER_HOST, str(worker_id)],
                    cwd=run_dir,  # worker log files are created in this run's folder
                    stdout=handle,
                    stderr=subprocess.STDOUT,
                )
            )

        try:
            server_code = server.wait(timeout=RUN_TIMEOUT_SECONDS)
        except subprocess.TimeoutExpired:
            print(f"ERROR: server exceeded {RUN_TIMEOUT_SECONDS} seconds.")
            terminate_process(server)
            server_code = server.returncode

        worker_deadline = time.monotonic() + WORKER_SHUTDOWN_GRACE_SECONDS
        for worker in worker_processes:
            try:
                worker.wait(timeout=max(0.0, worker_deadline - time.monotonic()))
            except subprocess.TimeoutExpired:
                terminate_process(worker)

        for handle in worker_handles:
            handle.flush()
        server_handle.flush()

        server_text = server_log.read_text(encoding="utf-8", errors="replace")
        worker_texts = [path.read_text(encoding="utf-8", errors="replace") for path in worker_logs]
        metrics = extract_metrics(server_text, worker_texts)
        worker_codes = [worker.returncode for worker in worker_processes]

        completed_all = metrics["tasks_completed"] == f"{TASK_COUNT}/{TASK_COUNT}"
        no_worker_errors = metrics["worker_errors"] == "0"
        process_success = server_code == 0 and all(code == 0 for code in worker_codes) and completed_all and no_worker_errors
        metrics["exactly_once"] = check_exactly_once(server_text)
        process_success = process_success and metrics["exactly_once"] == "PASS"

        if ack_drop_count:
            dropped_seen = "intentionally dropped ACK_RESULT" in server_text
            retry_seen = int(metrics["worker_ack_timeouts_and_retries"]) >= 1
            duplicates = metrics["duplicate_results_suppressed"]
            duplicate_seen = duplicates.isdigit() and int(duplicates) >= 1
            metrics["dropped_task_check"] = check_dropped_ack(server_text, worker_texts)
            evidence_ok = (
                dropped_seen
                and retry_seen
                and duplicate_seen
                and metrics["dropped_task_check"] == "PASS"
            )
            metrics["dropped_ack_evidence"] = "PASS" if evidence_ok else "INCOMPLETE - inspect logs"
        elif ack_delay == 0:
            clean = (
                metrics["worker_ack_timeouts_and_retries"] == "0"
                and metrics["duplicate_results_suppressed"] == "0"
            )
            metrics["baseline_check"] = "PASS" if clean else "FAIL - retries or duplicates seen"
            evidence_ok = clean
        else:
            delayed_count = len(re.findall(r"delaying ACK_RESULT.*150 ms", server_text))
            retries = int(metrics["worker_ack_timeouts_and_retries"])
            metrics["150ms_delayed_ack_count"] = str(delayed_count)
            metrics["delayed_ack_evidence"] = "PASS" if delayed_count > 0 else "NOT FOUND - inspect logs"
            metrics["unexpected_ack_retries"] = str(retries)
            metrics["retry_limit_check"] = (
                "PASS" if retries <= MAX_DELAYED_ACK_RETRIES
                else f"FAIL - {retries} retries, limit {MAX_DELAYED_ACK_RETRIES}"
            )
            evidence_ok = delayed_count > 0 and retries <= MAX_DELAYED_ACK_RETRIES

        success = process_success and evidence_ok
        metrics["server_exit_code"] = str(server_code)
        metrics["worker_exit_codes"] = ", ".join(str(code) for code in worker_codes)
        metrics["status"] = "PASS" if success else "CHECK LOGS"

        print(f"Result: {metrics['status']}")
        for key, value in metrics.items():
            print(f"  {key}: {value}")
        print(f"  server log: {server_log}")
        return success, metrics

    finally:
        for worker in worker_processes:
            terminate_process(worker)
        terminate_process(server)
        for handle in worker_handles:
            handle.close()
        server_handle.close()


def main() -> int:
    parser = argparse.ArgumentParser(description="Run ACK tests with server.py and worker.py.")
    parser.add_argument("--drop-only", action="store_true", help="Run only the dropped-ACK experiment.")
    parser.add_argument("--delayed-only", action="store_true", help="Run five 150 ms delayed-ACK experiments.")
    parser.add_argument("--baseline-only", action="store_true", help="Run only the no-fault baseline.")
    args = parser.parse_args()
    if args.drop_only + args.delayed_only + args.baseline_only > 1:
        parser.error("Choose only one of --baseline-only, --drop-only or --delayed-only.")

    require_files()
    RESULTS_DIR.mkdir(exist_ok=True)
    print("ACK reliability experiment runner")
    print(f"Using server: {SERVER_FILE.name}")
    print(f"Using worker: {WORKER_FILE.name}")
    print(f"Using protocol: {(BASE_DIR / 'Protocol.py').name}")
    print(f"Results folder: {RESULTS_DIR}")

    results: list[tuple[str, bool, dict[str, str]]] = []
    if not (args.drop_only or args.delayed_only):
        ok, metrics = run_one("baseline", ack_delay=0.0, ack_drop_count=0)
        results.append(("Baseline", ok, metrics))

    if not (args.delayed_only or args.baseline_only):
        ok, metrics = run_one("dropped_ack", ack_delay=0.0, ack_drop_count=1)
        results.append(("Dropped ACK", ok, metrics))

    if not (args.drop_only or args.baseline_only):
        for run_number in range(1, 6):
            label = f"delayed_ack_run_{run_number}"
            ok, metrics = run_one(label, ack_delay=0.15, ack_drop_count=0)
            results.append((f"Delayed ACK run {run_number}", ok, metrics))

    summary_path = RESULTS_DIR / "summary.txt"
    with summary_path.open("w", encoding="utf-8") as summary:
        summary.write("ACK reliability experiment summary\n")
        summary.write(f"Generated: {datetime.now().isoformat(timespec='seconds')}\n\n")
        for name, ok, metrics in results:
            summary.write(f"{name}: {'PASS' if ok else 'CHECK LOGS'}\n")
            for key, value in metrics.items():
                summary.write(f"  {key}: {value}\n")
            summary.write("\n")

    csv_path = RESULTS_DIR / "results.csv"
    write_csv(csv_path, results)

    print("\nAll requested experiments have finished.")
    print(f"Summary: {summary_path}")
    print(f"CSV: {csv_path}")
    print(f"Detailed logs: {RESULTS_DIR}")
    return 0 if all(ok for _, ok, _ in results) else 2


if __name__ == "__main__":
    raise SystemExit(main())
