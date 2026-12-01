# Benchmarks

Four scripts exercise the running stack and check the outcome against what
actually landed in ClickHouse. Start the stack first (`docker compose up -d`).
Results are printed and saved under `bench/results/` (git-ignored); numbers
depend on your hardware, so run them yourself.

| Script | What it does | Knobs (env) |
| --- | --- | --- |
| `bench/throughput.sh` | Drives the gateway at a fixed record rate, then reports achieved rate, loss, and ingest-to-stored latency percentiles. | `RATE`, `DURATION` |
| `bench/outage.sh` | Stops the Kafka broker mid-run, restarts it, and verifies every acknowledged reading was buffered, replayed and stored exactly once. | `RATE`, `OUTAGE_S` |
| `bench/crash.sh` | Sends SIGKILL to ClickHouse mid-run and verifies nothing acknowledged is missing once it is back, including rows that were only in its memory buffer. | `RATE` |
| `bench/traces.sh` | Replays one seeded traffic mix twice (store everything vs. tail sampling) and compares stored trace volume and fault coverage. | `TICKS`, `SEED`, `FAULT_RATE` |

```bash
RATE=20000 DURATION=120 bench/throughput.sh
RATE=5000 OUTAGE_S=60 bench/outage.sh
TICKS=600 bench/traces.sh
```

## How the numbers are measured

**Latency** is measured per reading, not per batch: the gateway stamps each
record with its ingest time, and the sink subtracts that from the wall clock
*after* ClickHouse acknowledges the insert containing it. At that point the
row is queryable; it is flushed to disk within the sink's flush interval (2 s
by default). Percentiles are exact (computed over every sample, not estimated
from a histogram).

**Loss and duplication** are checked by sequence number. The load generator
gives every reading a `(device_id, seq)` that is unique to the run; the
verifier flushes the buffer, then compares the count the gateway acknowledged
with the number of distinct pairs on disk.

**Trace volume** is the on-disk size of the spans table (`system.parts`)
after `OPTIMIZE ... FINAL`, for the same seeded input with sampling off and
on. Fault coverage joins stored traces against the simulator's ground-truth
fault log, which the sampler never sees.

Notes: `bench/outage.sh` stops and starts the `kafka` container,
`bench/crash.sh` kills and restarts `clickhouse`, and
`bench/traces.sh` restarts the sampler and simulator and truncates the span
tables. Use them on a scratch stack, not one whose data you care about.
