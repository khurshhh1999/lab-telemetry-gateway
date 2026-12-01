#!/usr/bin/env bash
# Replay one fixed, seeded traffic mix twice - once storing every trace, once
# through the tail sampler - and compare what ends up on disk.
#   TICKS=600 SEED=7 bench/traces.sh
source "$(dirname "$0")/lib.sh"
TICKS=${TICKS:-600}
SEED=${SEED:-7}
FAULT_RATE=${FAULT_RATE:-0.5}
require_stack

START=$(( $(date +%s) - 2 * TICKS - 600 ))
dc stop simulator >/dev/null 2>&1
# Forget ground truth left in this time window by earlier runs.
ch "ALTER TABLE lab.injected_faults DELETE WHERE started >= toDateTime($START) AND started < toDateTime($START + $TICKS) SETTINGS mutations_sync = 1"

settle() {  # wait until the sampler has seen no new traces for a few seconds
  local prev=-1 cur
  for _ in $(seq 1 200); do
    cur=$(ch "SELECT sum(traces_seen) FROM lab.sampler_stats")
    [ "$cur" = "$prev" ] && return 0
    prev=$cur; sleep 4
  done
}

pass() {  # pass <policy> <table>
  echo "==> policy=$1"
  settle
  ch "TRUNCATE TABLE lab.$2"
  SAMPLER_POLICY=$1 SAMPLER_TABLE=$2 docker compose up -d --force-recreate sampler >/dev/null 2>&1
  sleep 5
  tools labgw-simulator --gateway http://gateway:8080 --devices 200 --seed "$SEED" \
    --ticks "$TICKS" --fault-rate "$FAULT_RATE" --start "$START" 2>&1 | tail -1
  sleep 6; settle
  ch "OPTIMIZE TABLE lab.$2 FINAL"
}

pass all  spans_unsampled
pass tail spans

tools python -m bench.verify traces "$START" "$TICKS" | tee bench/results/traces.txt

docker compose up -d --force-recreate sampler simulator >/dev/null 2>&1
