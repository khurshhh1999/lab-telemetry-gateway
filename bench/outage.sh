#!/usr/bin/env bash
# Stop Kafka in the middle of a load run and verify that every acknowledged
# reading is replayed into ClickHouse once it returns.
#   RATE=5000 OUTAGE_S=60 bench/outage.sh
source "$(dirname "$0")/lib.sh"
RATE=${RATE:-5000}
OUTAGE_S=${OUTAGE_S:-60}
LEAD_S=20
TAIL_S=40
require_stack

out=$(mktemp)
echo "==> ${RATE} records/s; Kafka down for ${OUTAGE_S}s"
tools labgw-loadgen --gateway http://gateway:8080 --rate "$RATE" \
  --duration $((LEAD_S + OUTAGE_S + TAIL_S)) > "$out" &
loadgen=$!

sleep $((LEAD_S + 4))
down_ms=$(($(date +%s) * 1000))
echo "==> stopping kafka"
dc stop kafka >/dev/null 2>&1
sleep "$OUTAGE_S"
echo "==> starting kafka"
dc start kafka >/dev/null 2>&1
up_ms=$(($(date +%s) * 1000))

wait "$loadgen"
run=$(tail -1 "$out"); rm -f "$out"

echo "==> waiting for the spool to drain"
for _ in $(seq 1 120); do
  modes=$(for _ in $(seq 1 16); do curl -fsS localhost:8080/metrics | grep -o '"mode": *"[a-z]*"'; done | sort -u | grep -vc direct || true)
  [ "$modes" = "0" ] && break
  sleep 2
done
tools python -m bench.verify outage "$run" "$down_ms" "$up_ms" | tee bench/results/outage.txt
