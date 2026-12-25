#!/usr/bin/env bash
# Starts three replicas on this machine, kills the leader with SIGKILL, and shows
# that the cluster carries on and the killed one catches up.
set -euo pipefail
cd "$(dirname "$0")/.."

work=$(mktemp -d)
pids=(0 0 0 0)
stop() {
  for pid in "${pids[@]}"; do
    if [ "$pid" != 0 ]; then kill -9 "$pid" 2>/dev/null || true; fi
  done
  wait 2>/dev/null || true
  rm -rf "$work"
}
trap stop EXIT

quorum=$work/quorum
go build -o "$quorum" ./cmd/quorum
peers=1=127.0.0.1:9161,2=127.0.0.1:9162,3=127.0.0.1:9163
export QUORUM_SERVERS=127.0.0.1:9161,127.0.0.1:9162,127.0.0.1:9163

start() {
  "$quorum" serve -id "$1" -peers "$peers" -dir "$work/data$1" 2>>"$work/log$1" &
  pids[$1]=$!
}
say() { printf '\n%s\n' "$*"; }
show() { echo "\$ quorum $*"; "$quorum" "$@"; }

say "Three replicas start and elect a leader."
for id in 1 2 3; do start $id; done
"$quorum" put greeting hello # waits until there is a leader
show get greeting
show status

leader=$("$quorum" status | awk '$3 == "leader" { print $2 }')
say "Replica $leader leads. kill -9, no goodbye."
kill -9 "${pids[$leader]}"
wait "${pids[$leader]}" 2>/dev/null || true
pids[$leader]=0
show put greeting "still here"
show get greeting
show cas greeting "still here" "swapped"
show status

say "Replica $leader comes back and catches up."
start "$leader"
sleep 1
show status
show get greeting
