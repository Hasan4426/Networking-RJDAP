#!/usr/bin/env bash
# Usage: ./run_experiments.sh <baseline|crash|loss10|delay150|all> [runs]
# Env: SERVER_SCRIPT, WORKER_SCRIPT, BASE_SEED (default 1000)
#      CRASH_AFTER (default 20): kill -9 client 1 once it has started this many tasks
#      NO_NET=1  smoke test without tc/tcpdump (never use for real results)
set -euo pipefail
HERE=$(cd "$(dirname "$0")" && pwd)
SERVER_SCRIPT=$(realpath "${SERVER_SCRIPT:-$HERE/../server.py}")
WORKER_SCRIPT=$(realpath "${WORKER_SCRIPT:-$HERE/../worker.py}")
SCENARIO=${1:?usage: $0 <baseline|crash|loss10|delay150|all> [runs]}
RUNS=${2:-5}
BASE_SEED=${BASE_SEED:-1000}
NO_NET=${NO_NET:-0}
CRASH_AFTER=${CRASH_AFTER:-20}
SUDO=""; [ "$(id -u)" -ne 0 ] && SUDO="sudo"
RESULTS="$HERE/results/$(date +%Y%m%d_%H%M%S)_${SCENARIO}_seed${BASE_SEED}"

case $SCENARIO in
  all) SCENARIOS="baseline crash loss10 delay150" ;;
  baseline|crash|loss10|delay150) SCENARIOS=$SCENARIO ;;
  *) echo "unknown scenario: $SCENARIO" >&2; exit 1 ;;
esac
for f in "$SERVER_SCRIPT" "$WORKER_SCRIPT" "$(dirname "$SERVER_SCRIPT")/Protocol.py"; do
  [ -f "$f" ] || { echo "missing file: $f" >&2; exit 1; }
done
if [ "$NO_NET" != 1 ]; then
  for c in tc tcpdump ss; do command -v $c >/dev/null || { echo "missing tool: $c" >&2; exit 1; }; done
  [ -z "$SUDO" ] || sudo -v
  if ss -lun | grep -q ':1111 '; then echo "UDP port 1111 is already in use" >&2; exit 1; fi
fi

cleanup() {
  kill $(jobs -p) 2>/dev/null || true
  [ "$NO_NET" = 1 ] || bash "$HERE/netem.sh" remove
}
trap cleanup EXIT
trap 'exit 130' INT TERM

mkdir -p "$RESULTS"
{
  date -Is; uname -a; python3 --version; nproc; free -h
  grep PRETTY_NAME /etc/os-release
  tc -V 2>&1 || true; tcpdump --version 2>&1 || true
  echo "git commit: $(git -C "$HERE" rev-parse HEAD 2>/dev/null || echo none)"
  echo "uncommitted changes:"; git -C "$HERE" status --porcelain 2>/dev/null || true
  sha256sum "$SERVER_SCRIPT" "$WORKER_SCRIPT" "$(dirname "$SERVER_SCRIPT")/Protocol.py"
} > "$RESULTS/environment.txt"

for scenario in $SCENARIOS; do
  for run in $(seq 1 "$RUNS"); do
    dir="$RESULTS/$scenario/run_$run"; mkdir -p "$dir"
    seed=$((BASE_SEED + run))
    echo "=== $scenario run $run/$RUNS (seed $seed) ==="
    if [ "$NO_NET" != 1 ]; then
      [ -z "$SUDO" ] || sudo -v
      bash "$HERE/netem.sh" apply "$scenario" "$seed"
      bash "$HERE/netem.sh" show > "$dir/qdisc_config.txt"
      $SUDO tcpdump -i lo -n -U -Z "$(id -un)" -w "$dir/capture.pcap" udp port 1111 2> "$dir/tcpdump.txt" &
      sleep 1
    fi

    (cd "$dir" && exec env -u ACK_DELAY_SECONDS -u ACK_DROP_COUNT \
        timeout 900 python3 -u "$SERVER_SCRIPT" > server.log 2>&1) &
    server_pid=$!
    sleep 1
    pids=()
    for id in 1 2 3 4; do
      (cd "$dir" && exec python3 -u "$WORKER_SCRIPT" 127.0.0.1 $id > worker_$id.out 2>&1) &
      pids+=($!)
    done

    if [ "$scenario" = crash ]; then
      while kill -0 $server_pid 2>/dev/null; do
        started=$(grep -c 'starting at' "$dir/client_1.log" 2>/dev/null || true)
        if [ "${started:-0}" -ge "$CRASH_AFTER" ]; then
          if kill -9 "${pids[0]}" 2>/dev/null; then
            echo "$(date -Is) SIGKILL client 1 after $started task starts" > "$dir/crash.txt"
          fi
          break
        fi
        sleep 0.05
      done
    fi

    code=0; wait $server_pid || code=$?
    # A worker that lost all SHUTDOWN copies would idle for 300 s, so stop it
    sleep 2
    for pid in "${pids[@]}"; do kill "$pid" 2>/dev/null || true; done
    : > "$dir/worker_exit.txt"
    for i in "${!pids[@]}"; do
      status=0; wait "${pids[$i]}" 2>/dev/null || status=$?
      echo "$((i + 1)) $status" >> "$dir/worker_exit.txt"
    done

    if [ "$NO_NET" != 1 ]; then
      sleep 1
      $SUDO pkill -INT -f -- "-w $dir/capture.pcap" || true
      sleep 1
      bash "$HERE/netem.sh" show > "$dir/qdisc_stats.txt"
      bash "$HERE/netem.sh" remove
    fi
    python3 "$HERE/collect.py" run "$RESULTS" "$dir" "$scenario" "$run" "$seed" "$code"
  done
done
python3 "$HERE/collect.py" summary "$RESULTS"
echo "Results saved in $RESULTS"