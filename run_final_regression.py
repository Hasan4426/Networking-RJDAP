"""RJDAP final regression checks on temporary source copies."""
import argparse
import csv
import hashlib
import json
import re
import shutil
import sys
import tempfile
from datetime import datetime
from pathlib import Path

import run_baseline

FILES = ("Protocol.py", "server.py", "worker.py", "run_baseline.py")
CASES = ("lost_join", "lost_shutdown", "idle_accuracy")
WAIT = 0.75


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def patch(path, old, new):
    text = path.read_text(encoding="utf-8")
    require(text.count(old) == 1, f"Source changed: {path.name}; injection anchor not unique")
    path.write_text(text.replace(old, new, 1), encoding="utf-8")
    compile(path.read_text(encoding="utf-8"), str(path), "exec")


def inject(case, copy):
    if case == "lost_join":
        old = '        send_message(sock, p.MessageTypes.WORKER_JOIN, 0, 1, b"")'
        patch(copy / "worker.py", old,
              '        if WORKER_ID == 1 and retry == 1:\n'
              '            log("TEST: First WORKER_JOIN intentionally dropped")\n'
              '        else:\n    ' + old)
    elif case == "lost_shutdown":
        old = "                for worker_id, worker_address in workers.items():\n                    try:"
        patch(copy / "server.py", old,
              "                for worker_id, worker_address in workers.items():\n"
              "                    if shutdown_try == 1 and worker_id == 1:\n"
              '                        log("TEST: First SHUTDOWN intentionally dropped for Worker 1")\n'
              "                        continue\n"
              "                    try:")
    else:
        old = "            worker_ids = sorted(workers)"
        patch(copy / "server.py", old,
              '            log("TEST: Controlled 750 ms idle wait before first task")\n'
              f"            time.sleep({WAIT})\n" + old)


def idle_verify(text, worker):
    snapshots = [float(x) for x in re.findall(
        rf"METRIC_SNAPSHOT worker_id={worker} worker_idle_time_ms=([0-9.]+)", text)]
    final = re.findall(rf"METRIC worker_id={worker} worker_idle_time_ms=([0-9.]+)", text)
    require(snapshots and len(final) == 1, f"Missing idle metrics for Worker {worker}")
    require(snapshots[0] >= 700, f"Worker {worker}: controlled idle delay missing")
    require(snapshots == sorted(snapshots), f"Worker {worker}: idle counter decreased")
    require(abs(float(final[0]) - snapshots[-1]) < 0.002,
            f"Worker {worker}: final idle and last snapshot differ")
    # Cross-check cumulative waiting with independently timestamped worker log.
    # Start at worker startup and at each acknowledged task. Count only waits
    # which actually end in a METRIC_SNAPSHOT (implicit ACKs may skip a wait).
    def ms(t):
        h, m, s = t.split(":")
        return (int(h)*3600 + int(m)*60 + float(s))*1000
    start = None
    estimated = 0.0
    count = 0
    for line in text.splitlines():
        match = re.match(r"(\d\d:\d\d:\d\d\.\d+) \| (.*)", line)
        if not match:
            continue
        t, msg = ms(match[1]), match[2]
        if msg.startswith(f"Worker {worker} starting,") or re.fullmatch(r"task \d+ acknowledged(?: explicitly)?\.", msg):
            start = t
        elif msg.startswith(f"METRIC_SNAPSHOT worker_id={worker} "):
            require(start is not None, f"Worker {worker}: snapshot has no waiting start")
            estimated += (t-start) % 86400000
            count += 1
            start = None
    require(count == len(snapshots), f"Worker {worker}: timestamped snapshots missing")
    error = abs(float(final[0]) - estimated)
    # Timestamps are rounded to 1 ms; permit 2 ms per wait plus 50 ms
    # for log overhead and scheduling. This is an approximate independent check.
    tolerance = 2*count + 50
    require(error <= tolerance, f"Worker {worker}: idle log discrepancy {error:.3f} ms")
    return dict(worker_id=worker, controlled_wait_ms=750, first_snapshot_ms=snapshots[0],
                reported_idle_ms=float(final[0]), log_estimated_idle_ms=round(estimated, 3),
                absolute_difference_ms=round(error, 3), tolerance_ms=tolerance)


def write_csv(path, rows):
    with path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--project", type=Path, default=Path(__file__).resolve().parent)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    project = args.project.resolve()
    root = (args.output or project / "final_regression_logs").resolve() / datetime.now().strftime("%Y%m%d_%H%M%S_%f")
    root.mkdir(parents=True)
    hashes = {name: hashlib.sha256((project/name).read_bytes()).hexdigest() for name in FILES}
    (root/"experiment.json").write_text(json.dumps({
        "source_sha256": hashes, "platform": sys.platform, "python": sys.version,
        "scenarios": list(CASES), "injection": "temporary copies only",
        "idle_check": "750 ms pre-dispatch wait; monotonic snapshots; timestamp cross-check"
    }, indent=2), encoding="utf-8")
    results = []
    print(f"Results folder: {root}", flush=True)
    for number, case in enumerate(CASES, 1):
        folder = root/case
        row = dict(scenario=case, status="FAIL", task_completion_ms=None, reason="")
        try:
            with tempfile.TemporaryDirectory(prefix="rjdap_regression_") as tmp:
                copy = Path(tmp)
                for name in FILES:
                    shutil.copy2(project/name, copy/name)
                inject(case, copy)
                baseline = run_baseline.run_once(copy, folder, number)
                row["task_completion_ms"] = baseline["task_completion_ms"]
                require(baseline["status"] == "PASS", baseline["reason"])
                server_log = run_baseline.read_log(folder/"server.log")
                worker_log = run_baseline.read_log(folder/"worker_1.log")
                require("HEARTBEAT TIMEOUT" not in server_log, "Unexpected heartbeat timeout")
                if case == "lost_join":
                    require("TEST: First WORKER_JOIN intentionally dropped" in worker_log and
                            "JOIN retry=2" in worker_log, "JOIN injection/retry not observed")
                    require(re.search(r"Registered worker 1 at ", server_log), "Worker 1 not registered")
                    reason = "First JOIN dropped; retry registered Worker 1; all 1000 tasks passed"
                elif case == "lost_shutdown":
                    require("TEST: First SHUTDOWN intentionally dropped for Worker 1" in server_log,
                            "SHUTDOWN injection not observed")
                    require("Worker shutting down." in worker_log, "Worker 1 did not shut down")
                    reason = "First SHUTDOWN dropped; Worker 1 exited normally; all 1000 tasks passed"
                else:
                    require("TEST: Controlled 750 ms idle wait" in server_log, "Idle delay not injected")
                    metrics = [idle_verify(run_baseline.read_log(folder/f"worker_{w}.log"), w)
                               for w in range(1,5)]
                    write_csv(folder/"idle_metrics.csv", metrics)
                    reason = "Controlled idle wait measured; final metrics cross-checked; all 1000 tasks passed"
                row.update(status="PASS", reason=reason)
        except (RuntimeError, OSError, ValueError) as exc:
            row["reason"] = str(exc)
        folder.mkdir(exist_ok=True)
        (folder/"regression_result.json").write_text(json.dumps(row, indent=2), encoding="utf-8")
        results.append(row)
        write_csv(root/"results.csv", results)
        print(f"{case}: {row['status']} - {row['reason']}", flush=True)
    unchanged = all(hashlib.sha256((project/name).read_bytes()).hexdigest()==h for name,h in hashes.items())
    passed = sum(r["status"]=="PASS" for r in results)
    ok = passed==len(CASES) and unchanged
    (root/"summary.json").write_text(json.dumps({"status":"PASS" if ok else "FAIL",
         "passed":passed, "total":len(CASES), "original_sources_unchanged":unchanged}, indent=2), encoding="utf-8")
    print(f"Overall: {'PASS' if ok else 'FAIL'} ({passed}/{len(CASES)} passed)")
    print(f"Original source files unchanged: {unchanged}")
    print(f"Saved logs and results: {root}")
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
