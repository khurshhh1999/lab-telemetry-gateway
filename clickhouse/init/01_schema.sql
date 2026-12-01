CREATE DATABASE IF NOT EXISTS lab;

-- Equipment classes and their acceptable temperature band.
-- Device ids are "<kind>-<number>"; keep in sync with src/labgw/config.py.
CREATE TABLE IF NOT EXISTS lab.device_kinds
(
    kind     String,
    label    String,
    setpoint Float32,
    temp_lo  Float32,
    temp_hi  Float32
)
ENGINE = ReplacingMergeTree ORDER BY kind;

INSERT INTO lab.device_kinds VALUES
    ('ult', 'ULT freezer',   -80, -86, -70),
    ('frz', 'Freezer',       -20, -25, -15),
    ('ref', 'Refrigerator',    4,   2,   8),
    ('inc', 'CO2 incubator',  37,  36,  38);

CREATE DICTIONARY IF NOT EXISTS lab.kinds
(
    kind     String,
    label    String,
    setpoint Float32,
    temp_lo  Float32,
    temp_hi  Float32
)
PRIMARY KEY kind
SOURCE(CLICKHOUSE(DB 'lab' TABLE 'device_kinds' USER 'lab' PASSWORD 'lab'))
LAYOUT(COMPLEX_KEY_HASHED())
LIFETIME(MIN 30 MAX 60);

-- One row per reading, on disk. ts_ms / ingest_ms are insert-only (epoch milliseconds).
CREATE TABLE IF NOT EXISTS lab.readings_disk
(
    device_id LowCardinality(String),
    seq       UInt64,
    ts_ms     Int64 EPHEMERAL,
    ingest_ms Int64 EPHEMERAL,
    ts        DateTime64(3) DEFAULT fromUnixTimestamp64Milli(ts_ms) CODEC(Delta, ZSTD(1)),
    temp_c    Float32 CODEC(Gorilla, ZSTD(1)),
    door_open UInt8,
    fault     LowCardinality(String),
    ingest_ts DateTime64(3) DEFAULT fromUnixTimestamp64Milli(ingest_ms) CODEC(Delta, ZSTD(1)),
    stored_ts DateTime64(3) DEFAULT now64(3) CODEC(Delta, ZSTD(1)),
    trace_id  String CODEC(ZSTD(1)),
    -- Rows are ordered by device first, so time-range filters need help skipping granules.
    INDEX ts_range ts TYPE minmax GRANULARITY 1
)
ENGINE = ReplacingMergeTree
PARTITION BY toDate(ts)
ORDER BY (device_id, ts, seq)
TTL toDateTime(ts) + INTERVAL 30 DAY
SETTINGS
    -- Large merges bypass the page cache so they cannot starve inserts and Kafka of memory.
    min_merge_bytes_to_use_direct_io = 16777216,
    -- Frequent small inserts leave many merged-away parts behind; drop them promptly.
    old_parts_lifetime = 30;

-- What the sink writes to and everything else reads from. Inserts land in memory and are
-- queryable immediately; the sink flushes the buffer to lab.readings_disk every couple of
-- seconds, so each flush becomes one large part per layer instead of every micro-batch
-- becoming its own part to be merged again and again. The thresholds below are only a
-- backstop. Kafka offsets are committed after a completed flush, never before, so killing
-- ClickHouse cannot lose rows that were still in memory: they are consumed again.
CREATE TABLE IF NOT EXISTS lab.readings AS lab.readings_disk
ENGINE = Buffer(lab, readings_disk, 4, 5, 10, 100000, 1000000, 16000000, 256000000);

-- Latest state per device, maintained as readings reach disk. The fleet panels read this
-- (one row per device) instead of re-deriving "latest reading" from raw data on every refresh,
-- and excursion age stays correct however long the excursion has lasted.
CREATE TABLE IF NOT EXISTS lab.device_state
(
    device_id  LowCardinality(String),
    first_seen SimpleAggregateFunction(min, DateTime64(3)),
    last_seen  SimpleAggregateFunction(max, DateTime64(3)),
    last_ok    SimpleAggregateFunction(max, DateTime64(3)),
    latest     AggregateFunction(argMax, Tuple(temp_c Float32, door_open UInt8, fault String), DateTime64(3))
)
ENGINE = AggregatingMergeTree ORDER BY device_id;

CREATE MATERIALIZED VIEW IF NOT EXISTS lab.device_state_mv TO lab.device_state AS
SELECT
    device_id,
    min(ts) AS first_seen,
    max(ts) AS last_seen,
    maxIf(ts, temp_c BETWEEN dictGet('lab.kinds', 'temp_lo', tuple(substring(device_id, 1, 3)))
                         AND dictGet('lab.kinds', 'temp_hi', tuple(substring(device_id, 1, 3)))) AS last_ok,
    argMaxState(CAST((temp_c, door_open, toString(fault)), 'Tuple(temp_c Float32, door_open UInt8, fault String)'), ts) AS latest
FROM lab.readings_disk
GROUP BY device_id;

-- One row per device: current reading, limits, and when it was last seen / last in range.
CREATE VIEW IF NOT EXISTS lab.fleet AS
SELECT
    device_id,
    substring(device_id, 1, 3) AS kind,
    dictGet('lab.kinds', 'label', tuple(kind)) AS label,
    dictGet('lab.kinds', 'temp_lo', tuple(kind)) AS temp_lo,
    dictGet('lab.kinds', 'temp_hi', tuple(kind)) AS temp_hi,
    min(s.first_seen) AS first_seen,
    max(s.last_seen) AS last_seen,
    max(s.last_ok) AS last_ok,
    argMaxMerge(s.latest) AS latest,
    latest.temp_c AS temp_c,
    latest.door_open AS door_open,
    latest.fault AS fault,
    last_ok < last_seen AS in_excursion
FROM lab.device_state AS s
GROUP BY device_id;

-- Readings annotated with the device's limits.
CREATE VIEW IF NOT EXISTS lab.readings_checked AS
SELECT
    *,
    substring(device_id, 1, 3) AS kind,
    dictGet('lab.kinds', 'temp_lo', tuple(kind)) AS temp_lo,
    dictGet('lab.kinds', 'temp_hi', tuple(kind)) AS temp_hi,
    temp_c BETWEEN temp_lo AND temp_hi AS in_range
FROM lab.readings;

-- Sampled traces (written by the tail sampler).
CREATE TABLE IF NOT EXISTS lab.spans
(
    trace_id    String CODEC(ZSTD(1)),
    span_id     String CODEC(ZSTD(1)),
    parent_id   String CODEC(ZSTD(1)),
    service     LowCardinality(String),
    name        LowCardinality(String),
    start_us    Int64 EPHEMERAL,
    start       DateTime64(6) DEFAULT fromUnixTimestamp64Micro(start_us) CODEC(Delta, ZSTD(1)),
    duration_us UInt32,
    status      LowCardinality(String),
    device_id   LowCardinality(String),
    attrs       Map(LowCardinality(String), String),
    keep_reason LowCardinality(String)
)
ENGINE = MergeTree
PARTITION BY toDate(start)
ORDER BY (device_id, start)
TTL toDateTime(start) + INTERVAL 14 DAY;

-- Same shape, used by the trace benchmark to store an unsampled baseline.
CREATE TABLE IF NOT EXISTS lab.spans_unsampled AS lab.spans;

CREATE TABLE IF NOT EXISTS lab.sampler_stats
(
    ts          DateTime64(3),
    policy      LowCardinality(String),
    traces_seen UInt32,
    traces_kept UInt32,
    spans_seen  UInt32,
    spans_kept  UInt32,
    bytes_seen  UInt64,
    bytes_kept  UInt64
)
ENGINE = MergeTree ORDER BY ts TTL toDateTime(ts) + INTERVAL 14 DAY;

-- Ground truth from fault-injection rigs / the simulator.
CREATE TABLE IF NOT EXISTS lab.injected_faults
(
    device_id LowCardinality(String),
    fault     LowCardinality(String),
    start_ms  Int64 EPHEMERAL,
    end_ms    Int64 EPHEMERAL,
    started   DateTime64(3) DEFAULT fromUnixTimestamp64Milli(start_ms),
    ended     DateTime64(3) DEFAULT fromUnixTimestamp64Milli(end_ms)
)
ENGINE = ReplacingMergeTree ORDER BY (device_id, started);

-- Per-second gateway counters (deltas) per worker.
CREATE TABLE IF NOT EXISTS lab.gateway_stats
(
    ts_ms       Int64 EPHEMERAL,
    ts          DateTime64(3) DEFAULT fromUnixTimestamp64Milli(ts_ms),
    worker      UInt16,
    mode        LowCardinality(String),
    requests    UInt32,
    accepted    UInt32,
    rejected    UInt32,
    spooled     UInt32,
    replayed    UInt32,
    spool_bytes UInt64
)
ENGINE = ReplacingMergeTree ORDER BY (ts, worker) TTL toDateTime(ts) + INTERVAL 14 DAY;

-- Ingest -> ClickHouse-acknowledged latency for every record, one row per sink per second.
CREATE TABLE IF NOT EXISTS lab.pipeline_latency
(
    ts        DateTime64(3),
    sink      LowCardinality(String),
    records   UInt32,
    insert_ms Float32,
    lat_ms    Array(UInt16) CODEC(ZSTD(1))
)
ENGINE = MergeTree ORDER BY ts TTL toDateTime(ts) + INTERVAL 14 DAY;
