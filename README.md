# Lab Telemetry Gateway

[![CI](https://github.com/khurshhh1999/lab-telemetry-gateway/actions/workflows/ci.yml/badge.svg)](https://github.com/khurshhh1999/lab-telemetry-gateway/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

Monitoring pipeline for lab cold storage and incubation equipment. Freezers,
refrigerators and incubators report temperature, door state and fault codes
to an HTTP gateway; readings travel through Kafka into ClickHouse, and Grafana
answers the two questions a lab manager actually asks:

- **Which units are out of range, and for how long?** (excursion age)
- **Which units have gone quiet?** (data gaps)

It ships with a simulator for a 200-device fleet with injectable faults, so
the whole thing runs on a laptop with one command.

**[Live demo](https://lab-telemetry-gateway.vercel.app)** · [browser dashboard](https://lab-telemetry-gateway.vercel.app/dashboard/) (simulated data, no backend)

![Fleet dashboard](docs/dashboard.png)

## Quick start

Requires Docker.

```bash
git clone https://github.com/khurshhh1999/lab-telemetry-gateway.git
cd lab-telemetry-gateway
docker compose up -d --build
```

Open <http://localhost:3000> for the fleet dashboard. The simulator starts
injecting faults straight away; within a minute or two you will see
excursions age and silent devices appear.

Send a reading yourself:

```bash
curl -X POST localhost:8080/v1/readings -H 'content-type: application/json' -d '[{"device_id":"ult-900","seq":1,"ts_ms":'$(date +%s000)',"temp_c":-61.5,"door_open":1,"fault":"E21"}]'
```

`docker compose down -v` stops everything and deletes the data.

## How it works

```mermaid
flowchart LR
  D[Devices / simulator] -->|HTTP JSON| G[Gateway]
  G -->|readings| K[(Kafka)]
  G -.->|Kafka down| S[(Disk spool)]
  S -.->|replay| K
  K --> SK[Sink] --> CH[(ClickHouse)]
  G -->|traces| K
  K --> TS[Tail sampler] --> CH
  CH --> GF[Grafana]
```

| Component | Role |
| --- | --- |
| `labgw-gateway` | Validates readings, stamps ingest time and a trace id, produces to Kafka. Buffers to disk when Kafka is unreachable. |
| `labgw-sink` | Consumes Kafka in micro-batches and inserts into ClickHouse; commits offsets only for rows that have been flushed to disk. |
| `labgw-sampler` | Decides which traces are worth storing (see [Trace sampling](#trace-sampling)). |
| `labgw-simulator` | Seeded thermal model of a mixed fleet with fault injection. |
| `labgw-loadgen` | Fixed-rate load generator used by the benchmarks. |

### Surviving a Kafka outage

The gateway never drops an accepted reading because the broker is away. Its
router is a three-state machine:

1. **direct**: records go straight to Kafka.
2. **spool**: the broker is unreachable, or a delivery failed. Records are
   appended to segment files on disk. Anything that was in flight and not
   acknowledged is written there too by the delivery callback.
3. **drain**: the broker is back. The spool is replayed in order, with the
   original ingest timestamps, while new records queue behind it. When the
   reader catches up with the writer the router returns to *direct*.

The spool survives a gateway restart: the read position is checkpointed and
replay resumes from there. Delivery is at-least-once end to end; the
`ReplacingMergeTree` tables are keyed on `(device_id, ts, seq)`, so a replayed
duplicate collapses into the original row.

### Fast inserts without a pile of tiny parts

Low latency wants small, frequent inserts; MergeTree wants large, infrequent
ones, because every insert becomes a part that has to be merged again and
again. The sink therefore writes to `lab.readings`, a `Buffer` table in front
of the on-disk `lab.readings_disk`. Rows are queryable the moment the insert
is acknowledged, and reach disk as a handful of large parts when the sink
flushes the buffer every couple of seconds.

Rows in the buffer live in ClickHouse's memory, so the sink treats an
acknowledged insert as *not yet safe*. It commits Kafka offsets only for
batches acknowledged before a flush that has since completed. If ClickHouse
restarts between two flushes the sink notices, exits without committing, and
replays from its last commit when it comes back. `bench/crash.sh` kills
ClickHouse mid-run to check exactly this.

### Excursions and data gaps

Each equipment class has a temperature band (`lab.device_kinds`). A
materialized view keeps one row per device with its latest reading, when it
was last seen and when it was last in range (`lab.fleet`). From that the
dashboard shows the time since the last in-range reading (**excursion age**)
and since the last reading of any kind (**silence**), and lists closed gaps
in the selected time range. A device that
loses power stops reporting rather than reporting a fault, so silence is
treated as a first-class signal instead of an absence of alerts.

| Class | Id prefix | Limits (°C) |
| --- | --- | --- |
| ULT freezer | `ult-` | -86 to -70 |
| Freezer | `frz-` | -25 to -15 |
| Refrigerator | `ref-` | 2 to 8 |
| CO2 incubator | `inc-` | 36 to 38 |

### Trace sampling

Every request to the gateway produces a trace. Nearly all of them describe a
healthy unit reporting a normal temperature, and storing them all buries the
interesting ones. The sampler makes the keep/drop decision after the trace is
complete, with per-device context:

| Kept because | Reason tag |
| --- | --- |
| Validation error, device fault code, temperature excursion, door open | `error`, `fault`, `excursion`, `door` |
| First report after a reporting gap | `gap` |
| Buffered to disk during a Kafka outage, or unusually slow | `outage`, `slow` |
| Within `SAMPLER_CONTEXT_S` after the device's last anomaly (the recovery) | `context` |
| The last `SAMPLER_LOOKBACK` healthy traces before an anomaly (the lead-up) | `lookback` |
| A deterministic share of everything else | `baseline` |

Set `SAMPLER_POLICY=all` to store everything.

## API

### `POST /v1/readings`

Body: a JSON array of readings from one device.

| Field | Type | Notes |
| --- | --- | --- |
| `device_id` | string | `<kind>-<number>`, up to 32 chars |
| `seq` | integer | Per-device sequence number |
| `ts_ms` | integer | Device timestamp, epoch milliseconds |
| `temp_c` | number | |
| `door_open` | 0 / 1 | Optional |
| `fault` | string | Optional controller fault code |

Returns `202` with `{"accepted", "rejected", "trace_id"}`; `422` if no reading
in the batch was valid; `400` for a body that is not a JSON array; `503` if
the disk buffer is full. A W3C `traceparent` header is honoured.

### `GET /healthz`, `GET /metrics`

Liveness, and per-worker counters including the router mode and spool size.

## Configuration

Set through environment variables (see `docker-compose.yml`).

| Variable | Default | Meaning |
| --- | --- | --- |
| `GATEWAY_WORKERS` | 4 (compose) | Gateway processes sharing the port |
| `SPOOL_DIR` | `./spool` | Where the outage buffer lives |
| `SPOOL_MAX_BYTES` | 8 GiB | Gateway returns 503 beyond this |
| `SINK_WORKERS` | 2 | Sink processes in the consumer group |
| `SINK_BATCH_WAIT_S` | 0.025 | Longest a reading waits for its batch |
| `SINK_INSERT_THREADS` | 2 | Concurrent inserts per sink process |
| `SINK_FLUSH_INTERVAL_S` | 2 | How often buffered rows are forced to disk and offsets committed |
| `SAMPLER_POLICY` | `tail` | `tail` or `all` |
| `SAMPLER_BASELINE_RATIO` | 0.33 | Share of healthy traces kept |
| `SAMPLER_CONTEXT_S` | 30 | Seconds of post-anomaly context |
| `SAMPLER_LOOKBACK` | 3 | Healthy traces kept from before an anomaly |

## Benchmarks

`bench/` contains reproducible load, outage, crash and trace-sampling tests
that verify their own results against ClickHouse (loss, duplication, exact
latency percentiles, stored bytes). See [bench/README.md](bench/README.md).

```bash
make bench-throughput
make bench-outage
make bench-crash
make bench-traces
```

## Development

```bash
python -m venv .venv && . .venv/bin/activate
pip install -e '.[dev]'
pytest -q
ruff check . && ruff format --check .
```

Unit tests cover the spool, the router state machine (against a fake broker),
gateway validation, the sampling policy and the simulator, and need no
running services.

The landing page and browser demo live in [`site/`](site/) (Next.js, static
export).

## Limitations

- The compose stack is a single-node development setup: one Kafka broker, one
  ClickHouse server, default credentials. Do not expose it to a network you
  do not trust.
- Records that Kafka has accepted into the producer's in-memory queue but not
  yet acknowledged are lost if the gateway process is killed at that instant.
  Everything acknowledged or spooled is safe.
- A query can briefly miss rows that are in the middle of a buffer flush. The
  dashboards refresh every few seconds, so this is invisible there; anything
  that needs an exact count should read `lab.readings_disk` after a flush, as
  the benchmark verifier does.
- The gateway has no authentication; put it behind your own.

## License

[MIT](LICENSE)
