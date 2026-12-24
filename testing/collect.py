#!/usr/bin/env python3
"""Shared utility: turn run logs into CSV rows, and summarise them.

  collect.py run RESULTS_DIR RUN_DIR SCENARIO RUN SEED EXIT_CODE
  collect.py summary RESULTS_DIR
"""
import csv
import re
import statistics
import sys
from pathlib import Path

WORKERS = 4
TASKS = 1000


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
    )
    ok = (exit_code == "0" and row["tasks_completed"] == TASKS
          and row["double_counted_results"] == 0 and len(idle) == WORKERS)
    if scenario == "baseline":
        ok = ok and row["duplicate_executions"] == 0
    else:
        ok = ok and dropped > 0 and int(row["duplicate_results_dropped"] or 0) > 0
    row["result"] = "PASS" if ok else "FAIL"
    append(results / "runs.csv", row)
    print("  " + ", ".join(f"{k}={v}" for k, v in row.items()))


def summary(results):
    with (results / "runs.csv").open() as f:
        rows = list(csv.DictReader(f))
    metrics = ["total_completion_time_s", "reassigned_task_count",
               "duplicate_results_dropped", "mean_worker_idle_time_ms",
               "duplicate_executions", "netem_loss_pct"]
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
