"""Tail-based trace sampler.

The gateway publishes every trace to Kafka. Storing all of them is wasteful:
almost every trace describes a healthy device doing nothing interesting. The
sampler looks at each completed trace, plus what it already knows about the
device, and keeps:

* traces with an error, a device fault code, a temperature excursion or an
  open door;
* the first trace after a reporting gap;
* traces that were buffered to disk during a Kafka outage, and slow traces;
* every trace from a device for a short window after its last anomaly, and
  the last few healthy traces *before* the anomaly (lookback), so the lead-up
  and recovery are preserved;
* a deterministic share of everything else as a healthy baseline.
"""

from __future__ import annotations

import logging
import signal
import time
import zlib
from collections import defaultdict, deque
from dataclasses import dataclass, field
from datetime import UTC, datetime

import orjson
from confluent_kafka import Consumer

from . import config as C
from .sink import clickhouse_client

log = logging.getLogger("labgw.sampler")

SPAN_COLUMNS = [
    "trace_id", "span_id", "parent_id", "service", "name", "start_us", "duration_us",
    "status", "device_id", "attrs", "keep_reason",
]  # fmt: skip


@dataclass
class Policy:
    mode: str = "tail"  # "tail" or "all"
    baseline_ratio: float = 0.33
    context_s: float = 30.0
    lookback: int = 3
    gap_s: float = 10.0
    slow_ms: float = 250.0

    @classmethod
    def from_env(cls) -> Policy:
        return cls(
            C.SAMPLER_POLICY, C.SAMPLER_BASELINE_RATIO, C.SAMPLER_CONTEXT_S,
            C.SAMPLER_LOOKBACK, C.SAMPLER_GAP_S, C.SAMPLER_SLOW_MS,
        )  # fmt: skip


@dataclass
class _Device:
    last_ts_ms: int = 0
    last_anomaly_ms: int = -(10**15)
    recent: deque = field(default_factory=deque)


class TailSampler:
    """Pure decision logic: feed traces in per-device order, get back the spans to store."""

    def __init__(self, policy: Policy | None = None):
        self.policy = policy or Policy()
        self._devices: dict[str, _Device] = defaultdict(_Device)
        self.reasons: dict[str, int] = defaultdict(int)
        self.traces_seen = self.traces_kept = 0
        self.spans_seen = self.spans_kept = 0

    def offer(self, spans: list[dict]) -> list[tuple[str, list[dict]]]:
        """Return ``[(reason, spans), ...]`` for every trace to keep as a result of this one."""
        self.traces_seen += 1
        self.spans_seen += len(spans)
        root = spans[0]
        p = self.policy
        if p.mode == "all":
            return self._keep([("all", spans)])

        attrs = root["attrs"]
        dev = self._devices[root["device_id"]]
        ts_ms = int(attrs.get("reading_ts_ms") or root["start_us"] // 1000)
        gap = dev.last_ts_ms and ts_ms - dev.last_ts_ms > p.gap_s * 1000
        dev.last_ts_ms = max(dev.last_ts_ms, ts_ms)

        reason = ""
        if root["status"] == "error":
            reason = "error"
        elif "fault" in attrs:
            reason = "fault"
        elif "excursion" in attrs:
            reason = "excursion"
        elif "door_open" in attrs:
            reason = "door"
        elif gap:
            reason = "gap"

        if reason:
            out = [("lookback", s) for s in dev.recent]
            dev.recent.clear()
            dev.last_anomaly_ms = ts_ms
            out.append((reason, spans))
            return self._keep(out)

        if ts_ms - dev.last_anomaly_ms <= p.context_s * 1000:
            return self._keep([("context", spans)])
        if attrs.get("route") == "spool":
            return self._keep([("outage", spans)])
        if root["duration_us"] > p.slow_ms * 1000:
            return self._keep([("slow", spans)])
        if (zlib.crc32(root["trace_id"].encode()) % 10_000) < p.baseline_ratio * 10_000:
            return self._keep([("baseline", spans)])

        if p.lookback > 0:
            dev.recent.append(spans)
            if len(dev.recent) > p.lookback:
                dev.recent.popleft()
        return []

    def _keep(self, kept: list[tuple[str, list[dict]]]) -> list[tuple[str, list[dict]]]:
        for reason, spans in kept:
            self.reasons[reason] += 1
            self.traces_kept += 1
            self.spans_kept += len(spans)
        return kept


def run() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s sampler %(levelname)s %(message)s")
    alive = True

    def stop(*_):
        nonlocal alive
        alive = False

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)

    client = None
    while client is None and alive:
        try:
            client = clickhouse_client()
        except Exception as exc:  # noqa: BLE001
            log.warning("clickhouse not ready (%s)", exc)
            time.sleep(1)

    policy = Policy.from_env()
    sampler = TailSampler(policy)
    table = C.SAMPLER_TABLE
    consumer = Consumer(
        {
            "bootstrap.servers": C.KAFKA_BOOTSTRAP,
            "group.id": "labgw-sampler",
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
            "fetch.wait.max.ms": 50,
            "session.timeout.ms": 10_000,
            "heartbeat.interval.ms": 2_000,
            "reconnect.backoff.max.ms": 1_000,
            "log_level": 2,
        }
    )
    consumer.subscribe([C.TOPIC_SPANS])
    log.info("policy=%s baseline=%.2f context=%ss lookback=%d -> %s",
             policy.mode, policy.baseline_ratio, policy.context_s, policy.lookback, table)  # fmt: skip

    last = (0, 0, 0, 0)
    bytes_seen = bytes_kept = 0
    last_stats = time.monotonic()
    settings = {"input_format_skip_unknown_fields": 1}
    try:
        while alive:
            msgs = consumer.consume(num_messages=5000, timeout=0.25)
            rows: list[bytes] = []
            for m in msgs:
                if m.error() is not None:
                    continue
                raw = m.value()
                bytes_seen += len(raw)
                for reason, spans in sampler.offer(orjson.loads(raw)):
                    for s in spans:
                        s["keep_reason"] = reason
                        row = orjson.dumps(s)
                        bytes_kept += len(row)
                        rows.append(row)
            if rows:
                client.raw_insert(table, column_names=SPAN_COLUMNS, insert_block=b"\n".join(rows),
                                  fmt="JSONEachRow", settings=settings)  # fmt: skip
            if msgs:
                consumer.commit(asynchronous=True)

            now = time.monotonic()
            if now - last_stats >= 1.0:
                cur = (sampler.traces_seen, sampler.traces_kept, sampler.spans_seen, sampler.spans_kept)
                if cur != last:
                    d = [c - p for c, p in zip(cur, last, strict=True)]
                    client.insert(
                        "sampler_stats",
                        [[datetime.now(UTC), policy.mode, *d, bytes_seen, bytes_kept]],
                        column_names=["ts", "policy", "traces_seen", "traces_kept", "spans_seen",
                                      "spans_kept", "bytes_seen", "bytes_kept"],
                    )  # fmt: skip
                    last = cur
                    bytes_seen = bytes_kept = 0
                last_stats = now
    finally:
        consumer.close()


def main() -> None:
    run()


if __name__ == "__main__":
    main()
