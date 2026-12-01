#!/usr/bin/env bash
# Kill ClickHouse (SIGKILL) in the middle of a load run and verify that nothing the gateway
# acknowledged is missing afterwards, including rows that were only in ClickHouse's memory.
#   RATE=5000 bench/crash.sh
source "$(dirname "$0")/lib.sh"
RATE=${RATE:-5000}
require_stack

out=$(mktemp)
echo "==> ${RATE} records/s; killing clickhouse mid-run"
tools labgw-loadgen --gateway http://gateway:8080 --rate "$RATE" --duration 60 > "$out" &
loadgen=$!
sleep 25
dc kill -s KILL clickhouse >/dev/null 2>&1
sleep 5
dc start clickhouse >/dev/null 2>&1
wait "$loadgen"
run=$(tail -1 "$out"); rm -f "$out"
until ch "SELECT 1" >/dev/null 2>&1; do sleep 1; done
tools python -m bench.verify crash "$run" | tee bench/results/crash.txt
