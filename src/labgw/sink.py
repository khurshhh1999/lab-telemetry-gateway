"""Kafka -> ClickHouse sink.

Consumes JSON records and inserts them in micro-batches with ``JSONEachRow``
(no per-record parsing in Python). Inserts run concurrently; offsets are
committed in order, and only for batches that were acknowledged before a
completed flush of ClickHouse's in-memory buffer to disk, giving at-least-once
delivery even if ClickHouse is killed. Duplicates from
redelivery collapse in the ``ReplacingMergeTree`` tables.
"""

from __future__ import annotations

import logging
import multiprocessing
import signal
import threading
import time
from collections import deque
from concurrent.futures import Future, ThreadPoolExecutor, wait
from datetime import UTC, datetime

import clickhouse_connect
import numpy as np
from confluent_kafka import Consumer, KafkaError, TopicPartition

from . import config as C

log = logging.getLogger("labgw.sink")

# topic -> (table, insert columns)
ROUTES: dict[str, tuple[str, list[str]]] = {
    C.TOPIC_READINGS: (
        "readings",
        ["device_id", "seq", "ts_ms", "temp_c", "door_open", "fault", "ingest_ms", "trace_id"],
    ),
    C.TOPIC_FAULTS: ("injected_faults", ["device_id", "fault", "start_ms", "end_ms"]),
    C.TOPIC_STATS: (
        "gateway_stats",
        ["ts_ms", "worker", "mode", "requests", "accepted", "rejected", "spooled", "replayed", "spool_bytes"],
    ),
}

# Batches are small and frequent: parse and write each one on a single thread rather than
# paying to fan out across a thread pool for every insert.
_INSERT_SETTINGS = {
    "input_format_skip_unknown_fields": 1,
    "input_format_parallel_parsing": 0,
    "max_threads": 1,
    "max_insert_threads": 1,
}


def clickhouse_client():
    return clickhouse_connect.get_client(
        host=C.CH_HOST,
        port=C.CH_PORT,
        username=C.CH_USER,
        password=C.CH_PASSWORD,
        database=C.CH_DATABASE,
        autogenerate_session_id=False,  # clients are used from several threads
    )


class _Batch:
    """One consumed micro-batch: rows grouped by topic, plus what is needed to commit and time it."""

    __slots__ = ("groups", "stamps", "offsets", "latency", "insert_ms", "acked_at")

    def __init__(self, msgs):
        self.groups: dict[str, list[bytes]] = {}
        self.stamps: list[int] = []
        offsets: dict[tuple[str, int], int] = {}
        for m in msgs:
            err = m.error()
            if err is not None:
                if err.code() != KafkaError._PARTITION_EOF:
                    log.warning("consumer error: %s", err)
                continue
            topic = m.topic()
            self.groups.setdefault(topic, []).append(m.value())
            offsets[(topic, m.partition())] = m.offset() + 1
            if topic == C.TOPIC_READINGS:
                self.stamps.append(m.timestamp()[1])
        self.offsets = [TopicPartition(t, p, o) for (t, p), o in offsets.items()]
        self.latency = None
        self.insert_ms = 0.0
        self.acked_at = 0.0


class ServerRestarted(Exception):
    """ClickHouse restarted between two flushes, so rows it held in memory are gone."""


def _merge_offsets(acc, offsets):
    acc = acc or {}
    for tp in offsets:
        acc[(tp.topic, tp.partition)] = tp
    return acc


class _Inserter:
    """Runs inserts on a small thread pool, one ClickHouse connection per thread."""

    def __init__(self, threads: int, running):
        self._pool = ThreadPoolExecutor(threads, thread_name_prefix="insert")
        self._flusher = ThreadPoolExecutor(1, thread_name_prefix="flush")
        self._boot: int | None = None
        self._local = threading.local()
        self._running = running

    def submit(self, batch: _Batch) -> Future:
        return self._pool.submit(self._insert, batch)

    def _client(self):
        client = getattr(self._local, "client", None)
        if client is None:
            client = self._local.client = clickhouse_client()
        return client

    def _insert(self, batch: _Batch) -> _Batch:
        started = time.monotonic()
        for topic, values in batch.groups.items():
            table, columns = ROUTES[topic]
            block = b"\n".join(values)
            delay = 0.2
            while True:
                try:
                    self._client().raw_insert(
                        table, column_names=columns, insert_block=block, fmt="JSONEachRow",
                        settings=_INSERT_SETTINGS,
                    )  # fmt: skip
                    break
                except Exception as exc:  # noqa: BLE001 - retry; offsets stay uncommitted until success
                    if not self._running():
                        raise
                    log.warning("insert into %s failed (%s); retrying in %.1fs", table, exc, delay)
                    time.sleep(delay)
                    delay = min(delay * 2, 5.0)
        if batch.stamps:
            # Per-record ingest -> acknowledged latency, taken after ClickHouse has answered.
            acked_ms = time.time_ns() // 1_000_000
            lat = acked_ms - np.asarray(batch.stamps, dtype=np.int64)
            batch.latency = np.clip(lat, 0, 65535).astype(np.uint16)
            batch.insert_ms = (time.monotonic() - started) * 1000
        batch.acked_at = time.monotonic()
        return batch

    def flush(self) -> Future:
        """Force buffered readings to disk. Resolves to the time the flush was started."""
        return self._flusher.submit(self._flush)

    def _flush(self) -> float:
        client = self._client()
        started = time.monotonic()
        before = self._server_boot(client)
        client.command("OPTIMIZE TABLE readings")  # on a Buffer table this flushes every layer
        after = self._server_boot(client)
        previous, self._boot = self._boot, after
        if abs(after - before) > 1 or (previous is not None and abs(before - previous) > 1):
            raise ServerRestarted
        return started

    @staticmethod
    def _server_boot(client) -> int:
        """Approximate epoch second at which the ClickHouse server process started."""
        return int(client.command("SELECT toUnixTimestamp(now()) - uptime()"))

    def close(self) -> None:
        self._pool.shutdown(wait=False, cancel_futures=True)
        self._flusher.shutdown(wait=False, cancel_futures=True)


def run(worker: int, topics: list[str]) -> None:
    logging.basicConfig(level=logging.INFO, format=f"%(asctime)s sink[{worker}] %(levelname)s %(message)s")
    alive = True

    def stop(*_):
        nonlocal alive
        alive = False

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)

    stats_client = None
    while stats_client is None and alive:
        try:
            stats_client = clickhouse_client()
        except Exception as exc:  # noqa: BLE001
            log.warning("clickhouse not ready (%s)", exc)
            time.sleep(1)

    consumer = Consumer(
        {
            "bootstrap.servers": C.KAFKA_BOOTSTRAP,
            "group.id": "labgw-sink",
            "client.id": f"labgw-sink-{worker}",
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
            "fetch.wait.max.ms": 10,
            "queued.min.messages": 200_000,
            "partition.assignment.strategy": "cooperative-sticky",
            # Recover quickly after a broker outage.
            "session.timeout.ms": 10_000,
            "heartbeat.interval.ms": 2_000,
            "reconnect.backoff.max.ms": 1_000,
            "log_level": 2,
        }
    )
    consumer.subscribe(topics)
    log.info("consuming %s", ", ".join(topics))

    name = f"sink-{worker}"
    inserter = _Inserter(C.SINK_INSERT_THREADS, lambda: alive)
    # Inserts run concurrently so one slow insert only delays its own rows. Acknowledged rows sit
    # in ClickHouse's memory buffer until flushed, so offsets are committed strictly in consume
    # order and only for batches acknowledged before a flush that has since completed. Anything
    # newer is re-consumed after a crash and collapses into the existing rows.
    in_flight: deque[Future] = deque()
    settling: deque[_Batch] = deque()
    flushing: Future | None = None
    durable_until = 0.0
    last_flush = 0.0
    lat_parts: list[np.ndarray] = []
    lat_insert_ms = 0.0
    last_stats = time.monotonic()

    try:
        while alive:
            if len(in_flight) >= C.SINK_INSERT_THREADS * 2:
                wait([in_flight[0]], timeout=1.0)  # back-pressure: stop fetching until the oldest lands
            else:
                msgs = consumer.consume(num_messages=C.SINK_MAX_BATCH, timeout=C.SINK_BATCH_WAIT_S)
                if msgs:
                    batch = _Batch(msgs)
                    if batch.groups:
                        in_flight.append(inserter.submit(batch))

            while in_flight and in_flight[0].done():
                done = in_flight.popleft().result()
                settling.append(done)
                if done.latency is not None:
                    lat_parts.append(done.latency)
                    lat_insert_ms += done.insert_ms

            now = time.monotonic()
            if flushing is not None and flushing.done():
                try:
                    durable_until = flushing.result()
                except ServerRestarted:
                    # Acknowledged-but-unflushed rows died with the server. Exit without committing;
                    # the supervisor restarts us and we consume them again from the last commit.
                    log.error("clickhouse restarted with unflushed rows: restarting to replay from kafka")
                    raise SystemExit(1) from None
                except Exception as exc:  # noqa: BLE001 - nothing is committed; try again next interval
                    log.warning("flush failed: %s", exc)
                flushing = None
            if flushing is None and settling and now - last_flush >= C.SINK_FLUSH_INTERVAL_S:
                flushing, last_flush = inserter.flush(), now
            durable = None
            while settling and settling[0].acked_at <= durable_until:
                durable = _merge_offsets(durable, settling.popleft().offsets)
            if durable:
                consumer.commit(offsets=list(durable.values()), asynchronous=True)

            if lat_parts and now - last_stats >= 1.0:
                lat_all = np.concatenate(lat_parts)
                try:
                    stats_client.insert(
                        "pipeline_latency",
                        [
                            [
                                datetime.now(UTC),
                                name,
                                len(lat_all),
                                lat_insert_ms / len(lat_parts),
                                lat_all.tolist(),
                            ]
                        ],  # fmt: skip
                        column_names=["ts", "sink", "records", "insert_ms", "lat_ms"],
                    )
                except Exception as exc:  # noqa: BLE001 - stats are best effort
                    log.warning("could not write latency stats: %s", exc)
                lat_parts, lat_insert_ms, last_stats = [], 0.0, now
    finally:
        inserter.close()
        consumer.close()


def main() -> None:
    topics = list(ROUTES)
    if C.SINK_WORKERS <= 1:
        run(0, topics)
        return
    procs = [multiprocessing.Process(target=run, args=(i, topics)) for i in range(C.SINK_WORKERS)]
    for p in procs:
        p.start()

    stopping = False

    def stop(*_):
        nonlocal stopping
        stopping = True
        for p in procs:
            p.terminate()

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    # If one worker exits on its own (see ServerRestarted), take the rest down too and let the
    # container restart: the consumer group then resumes every partition from its last commit.
    while not stopping and all(p.is_alive() for p in procs):
        time.sleep(0.5)
    for p in procs:
        p.terminate()
    for p in procs:
        p.join()
    if not stopping:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
