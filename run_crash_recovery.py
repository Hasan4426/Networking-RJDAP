"""RJDAP Worker 1 crash experiment; Python standard library only.

Run from the project folder. Source files are copied, never modified.
The copy simulates 15 ms computation/task and exposes an in-task kill point.
Use --manual-pcap to capture the first two runs in Wireshark.
"""
import argparse
import csv
import hashlib
import json
import re
import shutil
import statistics
import subprocess
import sys
import tempfile
import time
from datetime import datetime
from pathlib import Path

TARGET = 161
WORK_DELAY = 0.015
GATE_DELAY = 0.35
FILES = ("Protocol.py", "server.py", "worker.py")


def read(path):
    return path.read_text(encoding="utf-8", errors="replace")


def now():
    return datetime.now().astimezone()


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def prepare(project, copy):
    for name in FILES:
        shutil.copy2(project / name, copy / name)
    path = copy / "worker.py"
    source = read(path)
    anchor = '            result = compute_task(task_id, number, iterations)'
    require(source.count(anchor) == 1,
            "Worker computation anchor changed; review instrumentation before running.")
    extra = (
        '\n            if WORKER_ID == 1 and task_id == 161:\n'
        '                log("TEST_CRASH_POINT task=161")\n'
        '                time.sleep(0.35)\n'
        '            time.sleep(0.015)'
    )
    path.write_text(source.replace(anchor, extra[1:] + "\n" + anchor, 1), encoding="utf-8")
    compile(read(path), str(path), "exec")


def summary_metric(text, pattern, label, cast=int):
    matches = re.findall(pattern, text, re.M)
    require(bool(matches), f"Missing {label}")
    return cast(matches[-1])


def write_csv(path, rows):
    if rows:
        with path.open("w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=list(rows[0]))
            writer.writeheader()
            writer.writerows(rows)


def run_once(project, folder, run):
    folder.mkdir(parents=True, exist_ok=True)
    row = dict(run=run, status="FAIL", total_completion_time_ms=None,
               reassigned_task_count=None, duplicate_results_dropped=None,
               heartbeat_detection_ms=None, completed_tasks=None,
               duplicate_completions=None, missing_tasks=None,
               false_heartbeat_timeouts=None, crash_task_id=TARGET,
               worker_1_idle_time_ms=None, worker_2_idle_time_ms=None,
               worker_3_idle_time_ms=None, worker_4_idle_time_ms=None,
               worker_1_tasks=None, worker_2_tasks=None, worker_3_tasks=None,
               worker_4_tasks=None, duration_ms=None, reason="")
    processes = {}
    handles = []
    started = time.monotonic()
    killed_at = None
    worker_rows = []
    with tempfile.TemporaryDirectory(prefix="rjdap_crash_") as tmp:
        copy = Path(tmp)
        def launch(key, name, args, log_name):
            handle = (folder / log_name).open("w", encoding="utf-8")
            handles.append(handle)
            proc = subprocess.Popen([sys.executable, "-B", "-u", str(copy / name), *args],
                                    cwd=folder, stdout=handle, stderr=subprocess.STDOUT)
            processes[key] = proc
            return proc
        try:
            prepare(project, copy)
            server = launch("server", "server.py", [], "server.log")
            server_log = folder / "server.log"
            startup = time.monotonic() + 10
            while "Server listening on" not in read(server_log):
                require(server.poll() is None and time.monotonic() < startup,
                        "Server failed to start (check port 1111 and server.log)")
                time.sleep(.02)
            for worker in range(1, 5):
                launch(worker, "worker.py", ["127.0.0.1", str(worker)], f"worker_{worker}.log")
            target_log = folder / "worker_1.log"
            deadline = time.monotonic() + 45
            while "TEST_CRASH_POINT task=161" not in read(target_log):
                require(all(p.poll() is None for p in processes.values()),
                        "A process ended before the intended crash")
                require(time.monotonic() < deadline, "Crash point was not reached")
                time.sleep(.005)
            target = processes[1]
            require(target.poll() is None, "Worker 1 already exited")
            require(not re.search(r"SEND TASK_RESULT task=161\b", read(target_log)),
                    "Worker 1 sent target result before kill")
            killed_at = now()
            target.kill()
            target.wait(timeout=5)
            (folder / "crash_event.txt").write_text(
                f"{killed_at.isoformat(timespec='milliseconds')} Worker 1 hard-killed during task {TARGET}\n"
                f"PID={target.pid}; exit_code={target.returncode}\n", encoding="utf-8")
            print(f"  Worker 1 killed during task {TARGET}; waiting for recovery...", flush=True)
            deadline = time.monotonic() + 120
            survivors = [p for key, p in processes.items() if key != 1]
            while any(p.poll() is None for p in survivors):
                require(all(p.poll() in (None, 0) for p in survivors),
                        "Server or surviving worker failed")
                require(time.monotonic() < deadline, "Recovery exceeded 120 seconds")
                time.sleep(.05)
            require(all(p.returncode == 0 for p in survivors), "Server or surviving worker failed")
            s = read(server_log)
            completions = re.findall(r"Task (\d+) completed: start=(-?\d+), task_id=(\d+), iterations=(\d+), result=(-?\d+)", s)
            ids = [int(t[0]) for t in completions]
            row.update(completed_tasks=len(ids), duplicate_completions=len(ids)-len(set(ids)),
                       missing_tasks=len(set(range(1, 1001))-set(ids)))
            row["total_completion_time_ms"] = 1000*summary_metric(s, r"Completed 1000/1000 tasks in ([\d.]+) seconds", "completion time", float)
            row["reassigned_task_count"] = summary_metric(s, r"reassigned_task_count=(\d+)", "reassignment count")
            row["duplicate_results_dropped"] = summary_metric(s, r"Duplicate results dropped: (\d+)", "duplicate suppression count")
            timeouts = re.findall(r"^\[([^\]]+)\] HEARTBEAT TIMEOUT worker=(\d+)\s*$", s, re.M)
            row["false_heartbeat_timeouts"] = sum(w != "1" for _, w in timeouts)
            detected = [t for t,w in timeouts if w == "1"]
            require(bool(detected), "No heartbeat timeout for Worker 1")
            row["heartbeat_detection_ms"] = round((datetime.fromisoformat(detected[0])-killed_at).total_seconds()*1000, 3)
            for worker in range(1, 5):
                log = read(folder / f"worker_{worker}.log")
                partial = worker == 1
                pattern = rf"METRIC{'_SNAPSHOT' if partial else ''} worker_id={worker} worker_idle_time_ms=([\d.]+)"
                idle = summary_metric(log, pattern, f"worker {worker} idle time", float)
                count = summary_metric(s, rf"Worker {worker} completed (\d+) tasks", f"worker {worker} task count")
                row[f"worker_{worker}_idle_time_ms"] = idle
                row[f"worker_{worker}_tasks"] = count
                worker_rows.append(dict(run=run, worker_id=worker, worker_idle_time_ms=idle,
                                        idle_time_status="partial_last_snapshot" if partial else "final",
                                        accepted_tasks=count,
                                        executions_logged=len(re.findall(r"\| task \d+:", log))))
                if not partial:
                    require("Worker shutting down." in log, f"Worker {worker} did not shut down normally")
            require(ids == list(range(1,1001)), "Tasks not completed exactly once in order")
            require(all(int(a)==100 and int(b)==int(t) and int(c)==5 and int(d)==int(a)+int(b)*int(c)
                        for t,a,b,c,d in completions), "Incorrect task result")
            require(sum(row[f"worker_{w}_tasks"] for w in range(1,5))==1000, "Invalid task distribution")
            require(not re.search(r"SEND TASK_RESULT task=161\b", read(target_log)), "Target result was sent before crash")
            require(all(re.search(rf"DECODE type=HEARTBEAT task=0 worker={w}\b", s)
                        for w in range(1,5)), "Missing heartbeat traffic")
            require(row["heartbeat_detection_ms"] >= 0, "Worker marked suspected before kill")
            require(row["false_heartbeat_timeouts"] == 0, "Healthy worker heartbeat timeout")
            require(re.search(rf"REASSIGN: Task {TARGET} from worker 1 to worker [234] ", s),
                    "Crashed task was not reassigned")
            after = s.split(f"HEARTBEAT TIMEOUT worker=1",1)[1]
            require(not re.search(r"SEND .*type=TASK_DISPATCH task=\d+ worker=1\b", after),
                    "Tasks dispatched to Worker 1 after heartbeat timeout")
            require(row["reassigned_task_count"] >= 1, "No task reassignment recorded")
            row.update(status="PASS", reason="1000 correct results exactly once; Worker 1 detected; target reassigned; survivors exited")
        except (OSError, RuntimeError, ValueError, subprocess.TimeoutExpired) as exc:
            row["reason"] = str(exc)
        finally:
            for proc in reversed(list(processes.values())):
                if proc.poll() is None:
                    proc.kill()
                    proc.wait(timeout=5)
            for handle in handles:
                handle.close()
            row["duration_ms"] = round((time.monotonic()-started)*1000,3)
            (folder / "result.json").write_text(json.dumps(row, indent=2), encoding="utf-8")
            write_csv(folder / "worker_metrics.csv", worker_rows)
    return row, worker_rows


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--project", type=Path, default=Path(__file__).resolve().parent)
    parser.add_argument("--runs", type=int, default=5)
    parser.add_argument("--output", type=Path, default=Path(__file__).resolve().parent/"crash_test_logs")
    parser.add_argument("--manual-pcap", action="store_true", help="Pause before and after first two runs for Wireshark")
    args=parser.parse_args()
    if args.runs<1: parser.error("--runs must be positive")
    project=args.project.resolve()
    for name in FILES:
        if not (project/name).is_file(): parser.error(f"Missing {project/name}")
    root=args.output.resolve()/now().strftime("%Y%m%d_%H%M%S_%f")
    root.mkdir(parents=True)
    config=dict(scenario="Worker Crash", source_sha256={name:hashlib.sha256((project/name).read_bytes()).hexdigest() for name in FILES},
                python=sys.version, platform=sys.platform, crash_task=TARGET, simulated_work_seconds=WORK_DELAY,
                crash_gate_seconds=GATE_DELAY, worker_1_idle="Partial last completed snapshot; not final",
                time_definition="Server task-loop wall time in ms; excludes startup and linger",
                capture="Manual Wireshark, if selected; capture validity requires inspection", runs=args.runs)
    (root/"experiment.json").write_text(json.dumps(config,indent=2), encoding="utf-8")
    results=[]; workers=[]
    print(f"Results folder: {root}", flush=True)
    for i in range(1,args.runs+1):
        folder=root/f"run_{i:02d}"
        if args.manual_pcap and i<=2:
            folder.mkdir()
            input(f"Start Wireshark loopback capture for run {i}, then press Enter...")
        row, per_worker=run_once(project,folder,i)
        results.append(row); workers.extend(per_worker)
        print(f"Run {i}/{args.runs}: {row['status']} - {row['reason']}",flush=True)
        write_csv(root/"results.csv",results)
        write_csv(root/"worker_metrics.csv",workers)
        if args.manual_pcap and i<=2:
            input(f"Stop capture and save as {folder / 'capture.pcapng'}; press Enter when saved...")
    passed=[r for r in results if r["status"]=="PASS"]
    stats=[]
    for field in ("total_completion_time_ms","reassigned_task_count","duplicate_results_dropped","heartbeat_detection_ms",
                  "worker_2_idle_time_ms","worker_3_idle_time_ms","worker_4_idle_time_ms"):
        vals=[r[field] for r in passed if r[field] is not None]
        if vals: stats.append(dict(metric=field,n=len(vals),min=min(vals),median=statistics.median(vals),max=max(vals)))
    write_csv(root/"summary.csv",stats)
    captures=[str(p.relative_to(root)) for p in root.glob("run_*/capture.pcapng") if p.stat().st_size>28]
    (root/"summary.json").write_text(json.dumps(dict(requested_runs=args.runs,passed_runs=len(passed),
        status="PASS" if len(passed)==args.runs else "FAIL",successful_run_statistics=stats,
        capture_files=captures, capture_note="Presence only, inspect actual PCAP traffic manually"),indent=2),encoding="utf-8")
    print(f"Overall: {'PASS' if len(passed)==args.runs else 'FAIL'} ({len(passed)}/{args.runs} passed)")
    print(f"Saved logs and results: {root}")
    return 0 if len(passed)==args.runs else 1


if __name__=="__main__":
    raise SystemExit(main())
