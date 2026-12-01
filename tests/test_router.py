import asyncio

from confluent_kafka import KafkaError

from labgw import config as C
from labgw.router import DIRECT, SPOOL, Router
from labgw.spool import Spool


class FakeMessage:
    def __init__(self, topic, value, key, ts):
        self._t, self._v, self._k, self._ts = topic, value, key, ts

    def topic(self):
        return self._t

    def value(self):
        return self._v

    def key(self):
        return self._k

    def timestamp(self):
        return (1, self._ts)


class FakeProducer:
    """Stands in for confluent_kafka.Producer; `up` toggles broker availability."""

    def __init__(self):
        self.up = True
        self.delivered = []
        self._pending = []

    def produce(self, topic, value, key, timestamp=0, on_delivery=None):
        self._pending.append((FakeMessage(topic, value, key, timestamp), on_delivery))

    def poll(self, _timeout):
        pending, self._pending = self._pending, []
        for msg, cb in pending:
            if self.up:
                self.delivered.append(msg)
            else:
                cb(KafkaError(KafkaError._MSG_TIMED_OUT), msg)

    def list_topics(self, topic, timeout=1.0):
        if not self.up:
            from confluent_kafka import KafkaException

            raise KafkaException(KafkaError(KafkaError._TRANSPORT))

        class Partition:
            leader = 1

        class Topic:
            error = None
            partitions = {0: Partition()}

        class Metadata:
            topics = {topic: Topic()}

        return Metadata()

    def flush(self, _timeout):
        self.poll(0)


async def wait_for(predicate, timeout=5.0):
    deadline = asyncio.get_running_loop().time() + timeout
    while not predicate():
        assert asyncio.get_running_loop().time() < deadline, "timed out"
        await asyncio.sleep(0.02)


async def test_outage_is_buffered_then_replayed_in_order(tmp_path):
    producer = FakeProducer()
    router = Router(producer=producer, spool=Spool(tmp_path))
    task = asyncio.create_task(router.run())

    def send(i):
        router.send(C.TOPIC_READINGS, b"ult-001", str(i).encode(), i)

    for i in range(10):
        send(i)
    await wait_for(lambda: len(producer.delivered) == 10)
    assert router.state == DIRECT

    producer.up = False
    for i in range(10, 15):  # in flight when the broker dies
        send(i)
    await wait_for(lambda: router.state == SPOOL)
    for i in range(15, 40):  # arrive during the outage
        send(i)
    assert len(producer.delivered) == 10
    assert router.spooled == 30

    producer.up = True
    await wait_for(lambda: router.state == DIRECT)
    await wait_for(lambda: len(producer.delivered) == 40)
    assert [int(m.value()) for m in producer.delivered] == list(range(40))
    assert [m.timestamp()[1] for m in producer.delivered] == list(range(40))  # original ingest times
    assert router.replayed == 30 and router.spool.empty

    send(40)
    await wait_for(lambda: len(producer.delivered) == 41)
    task.cancel()


async def test_starts_in_spool_mode_when_backlog_exists(tmp_path):
    spool = Spool(tmp_path)
    spool.append(0, b"k", b"left-over", 1)
    spool.close()

    producer = FakeProducer()
    router = Router(producer=producer, spool=Spool(tmp_path))
    assert router.state == SPOOL
    task = asyncio.create_task(router.run())
    await wait_for(lambda: router.state == DIRECT)
    await wait_for(lambda: len(producer.delivered) == 1)
    assert producer.delivered[0].value() == b"left-over"
    task.cancel()
