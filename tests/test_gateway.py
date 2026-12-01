import orjson
import pytest
from aiohttp.test_utils import TestClient, TestServer

from labgw import config as C
from labgw.gateway import Gateway, parse_traceparent


class RecordingRouter:
    state = "direct"

    def __init__(self):
        self.sent = []

        class _Spool:
            backlog_bytes = 0

        self.spool = _Spool()

    def send(self, topic, key, value, ts_ms):
        self.sent.append((topic, key, orjson.loads(value)))

    def snapshot(self):
        return {"mode": self.state}


@pytest.fixture
async def client():
    router = RecordingRouter()
    gw = Gateway(router=router)
    app = gw.app()
    app.cleanup_ctx.clear()  # no Kafka in unit tests
    async with TestClient(TestServer(app)) as c:
        c.router = router
        yield c


def reading(**over):
    base = {
        "device_id": "ult-001",
        "seq": 1,
        "ts_ms": 1_700_000_000_000,
        "temp_c": -79.5,
        "door_open": 0,
        "fault": "",
    }
    return {**base, **over}


async def test_accepts_valid_readings(client):
    resp = await client.post("/v1/readings", data=orjson.dumps([reading(), reading(seq=2)]))
    assert resp.status == 202
    body = await resp.json()
    assert body["accepted"] == 2 and body["rejected"] == 0
    readings = [m for m in client.router.sent if m[0] == C.TOPIC_READINGS]
    assert [r[2]["seq"] for r in readings] == [1, 2]
    assert readings[0][1] == b"ult-001"
    assert readings[0][2]["trace_id"] == body["trace_id"]
    assert readings[0][2]["ingest_ms"] > 0


@pytest.mark.parametrize(
    "bad",
    [
        {"device_id": ""},
        {"seq": -1},
        {"seq": "7"},
        {"ts_ms": 0},
        {"ts_ms": 99_999_999_999_999},
        {"temp_c": "cold"},
        {"temp_c": -400},
        {"temp_c": None},
        {"fault": "x" * 64},
    ],
)
async def test_rejects_malformed_readings(client, bad):
    resp = await client.post("/v1/readings", data=orjson.dumps([reading(**bad), reading(seq=9)]))
    assert resp.status == 202
    assert await resp.json() | {"trace_id": ""} == {"accepted": 1, "rejected": 1, "trace_id": ""}


async def test_rejects_non_array_body_and_all_bad_batches(client):
    assert (await client.post("/v1/readings", data=b"{not json")).status == 400
    assert (await client.post("/v1/readings", data=b'{"device_id": "ult-001"}')).status == 400
    assert (await client.post("/v1/readings", data=orjson.dumps([{"nope": 1}]))).status == 422


async def test_trace_marks_excursions_and_faults(client):
    await client.post("/v1/readings", data=orjson.dumps([reading(temp_c=-60.0, fault="E21", door_open=1)]))
    spans = next(m[2] for m in client.router.sent if m[0] == C.TOPIC_SPANS)
    root = spans[0]
    assert root["name"] == "gateway.ingest" and root["device_id"] == "ult-001"
    assert (
        root["attrs"]["excursion"] == "1"
        and root["attrs"]["fault"] == "E21"
        and root["attrs"]["door_open"] == "1"
    )
    assert {s["name"] for s in spans} == {
        "gateway.ingest",
        "gateway.decode",
        "gateway.validate",
        "gateway.route",
    }
    assert all(s["trace_id"] == root["trace_id"] for s in spans)
    assert all(s["parent_id"] == root["span_id"] for s in spans[1:])


async def test_in_range_reading_has_no_anomaly_attributes(client):
    await client.post("/v1/readings", data=orjson.dumps([reading()]))
    root = next(m[2] for m in client.router.sent if m[0] == C.TOPIC_SPANS)[0]
    assert not {"excursion", "fault", "door_open"} & set(root["attrs"])


def test_traceparent_is_honoured():
    trace, parent = parse_traceparent("00-" + "a" * 32 + "-" + "b" * 16 + "-01")
    assert trace == "a" * 32 and parent == "b" * 16
    trace, parent = parse_traceparent("garbage")
    assert len(trace) == 32 and parent == ""
