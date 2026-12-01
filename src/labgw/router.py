"""Kafka producer with an on-disk fallback.

The router is a three-state machine:

* ``direct``  - records go straight to Kafka.
* ``spool``   - Kafka is unreachable; records are appended to the disk spool.
* ``drain``   - Kafka is back; the spool is replayed in order while new
                records keep queueing behind it, then the router returns to
                ``direct``.

Anything Kafka fails to acknowledge is written to the spool by the delivery
callback, so a record accepted by the gateway is either acknowledged by the
broker or sitting on disk waiting to be replayed.
"""

from __future__ import annotations

import asyncio
import logging

from confluent_kafka import KafkaError, KafkaException, Producer

from . import config as C
from .spool import Spool

log = logging.getLogger("labgw.router")

DIRECT, SPOOL, DRAIN = "direct", "spool", "drain"
_TOPIC_IDX = {t: i for i, t in enumerate(C.TOPICS)}


class Router:
    def __init__(self, worker: int = 0, producer: Producer | None = None, spool: Spool | None = None):
        self.spool = spool or Spool(f"{C.SPOOL_DIR}/worker-{worker}", C.SPOOL_SEGMENT_BYTES)
        self.producer = producer or Producer(
            {
                "bootstrap.servers": C.KAFKA_BOOTSTRAP,
                "client.id": f"labgw-gateway-{worker}",
                "acks": "all",
                "linger.ms": 5,
                "batch.num.messages": 10000,
                "compression.type": "lz4",
                "queue.buffering.max.messages": 500_000,
                "queue.buffering.max.kbytes": 512 * 1024,
                "message.timeout.ms": 5000,
                "socket.timeout.ms": 3000,
                "reconnect.backoff.max.ms": 1000,
                "delivery.report.only.error": True,
                "log_level": 2,
                "error_cb": self._on_error,
            }
        )
        self.state = DIRECT if self.spool.empty else SPOOL
        self.produced = 0
        self.spooled = 0
        self.replayed = 0
        self.trips = 0

    # -- hot path -------------------------------------------------------

    def send(self, topic: str, key: bytes, value: bytes, ts_ms: int) -> None:
        if self.state is DIRECT:
            try:
                self.producer.produce(topic, value, key, timestamp=ts_ms, on_delivery=self._on_delivery)
                self.produced += 1
                return
            except BufferError:
                self._trip("producer queue full")
            except KafkaException as exc:
                self._trip(f"produce failed: {exc}")
        self.spool.append(_TOPIC_IDX[topic], key, value, ts_ms)
        self.spooled += 1

    def _on_delivery(self, err, msg) -> None:
        if err is None:
            return
        ts_ms = msg.timestamp()[1]
        self.spool.append(_TOPIC_IDX[msg.topic()], msg.key() or b"", msg.value(), ts_ms)
        self.spooled += 1
        self._trip(f"delivery failed: {err}")

    def _on_error(self, err: KafkaError) -> None:
        if err.code() == KafkaError._ALL_BROKERS_DOWN:
            self._trip("all brokers down")

    def _trip(self, reason: str) -> None:
        if self.state is not SPOOL:
            log.warning("kafka unavailable (%s): buffering to disk", reason)
            self.state = SPOOL
            self.trips += 1

    # -- background loop ------------------------------------------------

    async def run(self) -> None:
        loop = asyncio.get_running_loop()
        tick = 0
        while True:
            await asyncio.sleep(0.01)
            tick += 1
            self.producer.poll(0)
            if self.state is DIRECT:
                continue
            if tick % 5 == 0:
                self.spool.flush(sync=tick % 100 == 0)
            if self.state is SPOOL and tick % 100 == 0:
                if await loop.run_in_executor(None, self._probe):
                    log.info("kafka reachable: replaying %d spooled bytes", self.spool.backlog_bytes)
                    self.state = DRAIN
            if self.state is DRAIN:
                await self._drain()

    def _probe(self) -> bool:
        try:
            md = self.producer.list_topics(C.TOPIC_READINGS, timeout=1.0)
        except KafkaException:
            return False
        topic = md.topics.get(C.TOPIC_READINGS)
        if topic is None or topic.error is not None or not topic.partitions:
            return False
        return all(p.leader >= 0 for p in topic.partitions.values())

    async def _drain(self) -> None:
        chunks = 0
        while self.state is DRAIN:
            frames = self.spool.read(2000)
            if not frames:
                self.spool.commit()
                self.state = DIRECT
                log.info("spool drained: back to direct mode (%d records replayed)", self.replayed)
                return
            for i, (topic, key, value, ts_ms) in enumerate(frames):
                while self.state is DRAIN:
                    try:
                        self.producer.produce(
                            C.TOPICS[topic], value, key, timestamp=ts_ms, on_delivery=self._on_delivery
                        )
                        self.replayed += 1
                        break
                    except BufferError:
                        self.producer.poll(0)
                        await asyncio.sleep(0.005)
                if self.state is not DRAIN:
                    # Kafka went away again mid-chunk: put the remainder back.
                    for t, k, v, ts in frames[i:]:
                        self.spool.append(t, k, v, ts)
                    break
            chunks += 1
            if chunks % 20 == 0:
                self.spool.commit()
            self.producer.poll(0)
            await asyncio.sleep(0)
        self.spool.commit()

    def close(self) -> None:
        self.producer.flush(5)
        self.spool.close()

    def snapshot(self) -> dict:
        return {
            "mode": self.state,
            "produced": self.produced,
            "spooled": self.spooled,
            "replayed": self.replayed,
            "trips": self.trips,
            "spool_bytes": self.spool.backlog_bytes,
        }
