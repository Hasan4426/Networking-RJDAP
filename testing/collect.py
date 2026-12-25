#!/usr/bin/env python3
"""Shared utility: turn run logs into CSV rows, and summarise them.

  collect.py run RESULTS_DIR RUN_DIR SCENARIO RUN SEED EXIT_CODE
  collect.py summary RESULTS_DIR
"""
import csv
import re
import statistics
import struct
import sys
from collections import Counter
from pathlib import Path

WORKERS = 4
TASKS = 1000
SERVER_PORT = 1111
TASK_RESULT = 4   # MessageTypes.TASK_RESULT in Protocol.py
MAX_SENDS = 8     # MAX_ATTEMPTS in worker.py


def max_result_sends(path):
    """Most times any one TASK_RESULT datagram was sent to the server.

    Heartbeats and joins repeat by design, so only results are counted. Reads a
    classic pcap of loopback (Ethernet framing). Returns "" if there is no
    usable capture.
    """
    data = path.read_bytes() if path.exists() else b""
    if len(data) < 24:
        return ""
    order = "<" if data[:4] in (b"\xd4\xc3\xb2\xa1", b"\x4d\x3c\xb2\xa1") else ">"
    if struct.unpack(order + "I", data[20:24])[0] != 1:
        return ""
    pos, seen = 24, Counter()
    while pos + 16 <= len(data):
        size = struct.unpack(order + "I", data[pos + 8:pos + 12])[0]
        frame = data[pos + 16:pos + 16 + size]
        pos += 16 + size
        if len(frame) < 42 or frame[12:14] != b"\x08\x00" or frame[23] != 17:
            continue
        udp = 14 + 4 * (frame[14] & 0x0F)
        source, dest, length = struct.unpack("!HHH", frame[udp:udp + 6])
        payload = frame[udp + 8:udp + length]
        # Protocol.py header: byte 0 is the version, byte 1 the message type
        if dest == SERVER_PORT and len(payload) > 1 and payload[1] == TASK_RESULT:
            seen[source, payload] += 1
    return max(seen.values(), default="")


def read(path):
    return path.read_text(errors="replace") if path.exists() else ""


def last(pattern, text, default=""):
    found = re.findall(pattern, text)
    return found[-1] if found else default


def append(path, row):
    new = not path.exists()
    with path.open("a", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=list(row))
        if new:
            writer.writeheader()
        writer.writerow(row)


def collect(results, run_dir, scenario, run, seed, exit_code):
    server = read(run_dir / "server.log")
    completed = re.findall(r"\] Task (\d+) completed:", server)

    executed, idle = [], []
    for wid in range(1, WORKERS + 1):
        text = read(run_dir / f"client_{wid}.log")
        executed += re.findall(r"task (\d+): starting at", text)
        # A killed worker has no final METRIC line, so fall back to the last snapshot
        value = last(r"METRIC(?:_SNAPSHOT)? worker_id=\d+ worker_idle_time_ms=([\d.]+)", text)
        if value:
            idle.append(float(value))
        done = last(rf"Worker {wid} completed (\d+) tasks", server, 0)
        append(results / "tasks_per_worker.csv",
               dict(scenario=scenario, run=run, worker_id=wid,
                    tasks_completed=done, idle_time_ms=value))

    # netem's own counters show the loss that was really applied
    stats = re.search(r"qdisc netem.*?Sent \d+ bytes (\d+) pkt \(dropped (\d+)",
                      read(run_dir / "qdisc_stats.txt"), re.S)
    sent, dropped = (int(stats[1]), int(stats[2])) if stats else (0, 0)

    crashed = (run_dir / "crash.txt").exists()
    # Tasks the server moved off client 1 that another client then completed
    moved = set(re.findall(r"REASSIGN: Task (\d+) from worker 1 to worker [234]\b", server))
    taken_over = len(moved & set(completed))
    # A worker failed if it printed a traceback, or exited other than cleanly (0)
    # or by our end-of-run SIGTERM (143). The deliberately killed client is excluded.
    failed = set()
    for line in read(run_dir / "worker_exit.txt").split("\n"):
        if line and line.split()[1] not in ("0", "143"):
            failed.add(int(line.split()[0]))
    for wid in range(1, WORKERS + 1):
        logs = read(run_dir / f"client_{wid}.log") + read(run_dir / f"worker_{wid}.out")
        if "Traceback (most recent call last)" in logs:
            failed.add(wid)
    if crashed:
        failed.discard(1)

    row = dict(
        scenario=scenario, run=run, seed=seed, exit_code=exit_code,
        tasks_completed=len(set(completed)),
        total_completion_time_s=last(r"tasks in ([\d.]+) seconds", server),
        reassigned_task_count=last(r"reassigned_task_count=(\d+)", server),
        duplicate_results_dropped=last(r"Duplicate results dropped: (\d+)", server),
        mean_worker_idle_time_ms=round(statistics.mean(idle), 3) if idle else "",
        duplicate_executions=len(executed) - len(set(executed)),
        double_counted_results=len(completed) - len(set(completed)),
        netem_packets_dropped=dropped,
        netem_loss_pct=round(100 * dropped / (sent + dropped), 2) if stats else "",
        netem_packets_sent=sent,
        client1_killed=int(crashed),
        reassigned_from_client1=taken_over if crashed else "",
        worker_errors=len(failed),
        max_result_sends=max_result_sends(run_dir / "capture.pcap"),
    )
    ids = {int(i) for i in completed}
    checks = {
        "server_exit": exit_code == "0",
        "all_tasks": len(ids) == TASKS and max(ids) - min(ids) == TASKS - 1,
        "no_double_count": row["double_counted_results"] == 0,
        "no_worker_errors": not failed,
        # the killed client may die before writing its first idle snapshot
        "worker_metrics": len(idle) >= (WORKERS - 1 if scenario == "crash" else WORKERS),
    }
    if scenario == "baseline":
        checks["no_duplicate_exec"] = row["duplicate_executions"] == 0
        checks["in_order"] = [int(i) for i in completed] == list(range(1, TASKS + 1))
    elif scenario == "crash":
        checks["client1_killed"] = crashed
        checks["reassigned"] = int(row["reassigned_task_count"] or 0) > 0 and taken_over > 0
    elif scenario == "loss10":
        checks["loss_applied"] = dropped > 0
        checks["suppression_triggered"] = int(row["duplicate_results_dropped"] or 0) > 0
    elif scenario == "delay150":
        config = read(run_dir / "qdisc_config.txt")
        checks["delay_applied"] = bool(re.search(r"delay 150(\.0)?ms", config)) and sent > 0
        sends = row["max_result_sends"]
        checks["bounded_retransmits"] = sends != "" and sends <= MAX_SENDS
    row["failed_checks"] = " ".join(name for name, good in checks.items() if not good)
    ok = not row["failed_checks"]
    row["result"] = "PASS" if ok else "FAIL"
    append(results / "runs.csv", row)
    print("  " + ", ".join(f"{k}={v}" for k, v in row.items()))


def summary(results):
    with (results / "runs.csv").open() as f:
        rows = list(csv.DictReader(f))
    metrics = ["total_completion_time_s", "reassigned_task_count",
               "duplicate_results_dropped", "mean_worker_idle_time_ms",
               "duplicate_executions", "netem_loss_pct",
               "max_result_sends", "worker_errors"]
    out = results / "summary.csv"
    out.unlink(missing_ok=True)
    for scenario in sorted({r["scenario"] for r in rows}):
        group = [r for r in rows if r["scenario"] == scenario]
        for metric in metrics:
            values = [float(r[metric]) for r in group if r[metric] != ""]
            if values:
                append(out, dict(scenario=scenario, metric=metric, runs=len(values),
                                 min=min(values), median=statistics.median(values),
                                 max=max(values)))
    print(out.read_text() if out.exists() else "no data")


if __name__ == "__main__":
    if sys.argv[1] == "run":
        collect(Path(sys.argv[2]), Path(sys.argv[3]), *sys.argv[4:8])
    else:
        summary(Path(sys.argv[2]))