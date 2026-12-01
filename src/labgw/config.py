"""Runtime configuration, read from environment variables."""

from __future__ import annotations

import os
from dataclasses import dataclass


def _env(name: str, default, cast=None):
    raw = os.environ.get(name)
    if raw is None or raw == "":
        return default
    return (cast or type(default))(raw)


KAFKA_BOOTSTRAP: str = _env("KAFKA_BOOTSTRAP", "localhost:19092")

CH_HOST: str = _env("CLICKHOUSE_HOST", "localhost")
CH_PORT: int = _env("CLICKHOUSE_PORT", 8123)
CH_USER: str = _env("CLICKHOUSE_USER", "lab")
CH_PASSWORD: str = _env("CLICKHOUSE_PASSWORD", "lab")
CH_DATABASE: str = _env("CLICKHOUSE_DB", "lab")

TOPIC_READINGS = "lab.readings"
TOPIC_SPANS = "lab.spans"
TOPIC_FAULTS = "lab.faults"
TOPIC_STATS = "lab.gateway-stats"
TOPICS = (TOPIC_READINGS, TOPIC_SPANS, TOPIC_FAULTS, TOPIC_STATS)

# Gateway
GATEWAY_PORT: int = _env("GATEWAY_PORT", 8080)
GATEWAY_WORKERS: int = _env("GATEWAY_WORKERS", 2)
SPOOL_DIR: str = _env("SPOOL_DIR", "./spool")
SPOOL_SEGMENT_BYTES: int = _env("SPOOL_SEGMENT_BYTES", 64 << 20)
SPOOL_MAX_BYTES: int = _env("SPOOL_MAX_BYTES", 8 << 30)
MAX_BODY_BYTES: int = _env("MAX_BODY_BYTES", 4 << 20)
MAX_CLOCK_SKEW_MS: int = _env("MAX_CLOCK_SKEW_MS", 24 * 3600 * 1000)

# Sink
SINK_WORKERS: int = _env("SINK_WORKERS", 2)
SINK_BATCH_WAIT_S: float = _env("SINK_BATCH_WAIT_S", 0.025)
SINK_MAX_BATCH: int = _env("SINK_MAX_BATCH", 50_000)
SINK_INSERT_THREADS: int = _env("SINK_INSERT_THREADS", 2)
SINK_FLUSH_INTERVAL_S: float = _env("SINK_FLUSH_INTERVAL_S", 2.0)

# Trace sampler
SAMPLER_POLICY: str = _env("SAMPLER_POLICY", "tail")  # "tail" or "all"
SAMPLER_BASELINE_RATIO: float = _env("SAMPLER_BASELINE_RATIO", 0.33)
SAMPLER_CONTEXT_S: float = _env("SAMPLER_CONTEXT_S", 30.0)
SAMPLER_LOOKBACK: int = _env("SAMPLER_LOOKBACK", 3)
SAMPLER_GAP_S: float = _env("SAMPLER_GAP_S", 10.0)
SAMPLER_SLOW_MS: float = _env("SAMPLER_SLOW_MS", 250.0)
SAMPLER_TABLE: str = _env("SAMPLER_TABLE", "spans")


@dataclass(frozen=True)
class Kind:
    """An equipment class and its acceptable temperature band (deg C)."""

    label: str
    setpoint: float
    low: float
    high: float


# Device ids are "<kind>-<number>", e.g. "ult-014". Keep in sync with
# clickhouse/init/01_schema.sql (lab.device_kinds).
KINDS: dict[str, Kind] = {
    "ult": Kind("ULT freezer", -80.0, -86.0, -70.0),
    "frz": Kind("Freezer", -20.0, -25.0, -15.0),
    "ref": Kind("Refrigerator", 4.0, 2.0, 8.0),
    "inc": Kind("CO2 incubator", 37.0, 36.0, 38.0),
}


def kind_of(device_id: str) -> Kind | None:
    return KINDS.get(device_id[:3])
