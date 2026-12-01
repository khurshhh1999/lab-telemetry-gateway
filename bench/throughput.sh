#!/usr/bin/env bash
# Drive the gateway at a fixed record rate, then verify delivery and latency in ClickHouse.
#   RATE=20000 DURATION=120 bench/throughput.sh
source "$(dirname "$0")/lib.sh"
RATE=${RATE:-20000}
DURATION=${DURATION:-120}
require_stack

echo "==> ${RATE} records/s for ${DURATION}s"
run=$(tools labgw-loadgen --gateway http://gateway:8080 --rate "$RATE" --duration "$DURATION" | tail -1)
sleep 5
tools python -m bench.verify throughput "$run" | tee bench/results/throughput.txt
