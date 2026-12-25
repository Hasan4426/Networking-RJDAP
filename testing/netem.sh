#!/usr/bin/env bash
# Usage: ./netem.sh apply <baseline|crash|loss10|delay150> [seed] | remove | show
#   loss10   = 10% loss on UDP port 1111, both directions
#   delay150 = 150 ms delay on server outbound only (source port 1111)
# Impairs ONLY UDP port 1111 on loopback, so the rest of the machine is unaffected.
set -euo pipefail
IF=lo
PORT=1111
SUDO=""; [ "$(id -u)" -ne 0 ] && SUDO="sudo"

remove() { $SUDO tc qdisc del dev $IF root 2>/dev/null || true; }

apply() {
  local scenario=$1 seed=${2:-1}
  remove
  case $scenario in
    baseline|crash) return 0 ;;
    loss10|delay150) ;;
    *) echo "unknown scenario: $scenario" >&2; exit 1 ;;
  esac
  # 4 bands; all normal traffic uses band 1, only filtered packets reach band 4
  $SUDO tc qdisc add dev $IF root handle 1: prio bands 4 priomap 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0
  local dirs="sport dport"
  if [ "$scenario" = delay150 ]; then
    dirs="sport"
    $SUDO tc qdisc add dev $IF parent 1:4 handle 40: netem limit 10000 delay 150ms
  elif ! $SUDO tc qdisc add dev $IF parent 1:4 handle 40: netem limit 10000 loss 10% seed "$seed" 2>/dev/null; then
    echo "WARNING: netem 'seed' not supported here; loss pattern is not reproducible" >&2
    $SUDO tc qdisc add dev $IF parent 1:4 handle 40: netem limit 10000 loss 10%
  fi
  for dir in $dirs; do
    $SUDO tc filter add dev $IF parent 1: protocol ip prio 1 u32 \
      match ip protocol 17 0xff match ip $dir $PORT 0xffff flowid 1:4
  done
}

case ${1:-} in
  apply)  apply "${2:?scenario}" "${3:-1}" ;;
  remove) remove ;;
  show)   $SUDO tc -s qdisc show dev $IF; $SUDO tc filter show dev $IF ;;
  *) echo "usage: $0 apply <baseline|crash|loss10|delay150> [seed] | remove | show" >&2; exit 1 ;;
esac