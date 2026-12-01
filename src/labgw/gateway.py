"""HTTP ingest gateway.

``POST /v1/readings`` accepts a JSON array of readings from one device::

    [{"device_id": "ult-014", "seq": 8812, "ts_ms": 1764600000123,
      "temp_c": -79.6, "door_open": 0, "fault": ""}]

Each reading is validated, stamped with the ingest time and a trace id, and
handed to the :class:`~labgw.router.Router`, which delivers it to Kafka or,
when Kafka is down, to the disk spool for later replay.
"""

from __future__ import annotations

import asyncio
import logging
import multiprocessing
import secrets
import signal
import time

import orjson
from aiohttp import web

from . import config as C
from .router import Router

log = logging.getLogger("labgw.gateway")
_dumps = orjson.dumps


def parse_traceparent(header: str | None) -> tuple[str, str]:
    """Return (trace_id, parent_span_id) from a W3C traceparent header, or mint a new trace."""
    if header:
        parts = header.split("-")
        if len(parts) == 4 and len(parts[1]) == 32 and len(parts[2]) == 16:
            return parts[1], parts[2]
    return secrets.token_hex(16), ""


class Gateway:
    def __init__(self, worker: int = 0, router: Router | None = None):
        self.worker = worker
        self.router = router or Router(worker)
        self.requests = 0
        self.accepted = 0
        self.rejected = 0
        self._last = (0, 0, 0, 0, 0)

    # -- handlers -------------------------------------------------------

    async def readings(self, request: web.Request) -> web.Response:
        t0 = time.time_ns()
        if self.router.spool.backlog_bytes > C.SPOOL_MAX_BYTES:
            return web.json_response({"error": "buffer full, retry later"}, status=503)
        body = await request.read()
        try:
            batch = orjson.loads(body)
        except orjson.JSONDecodeError:
            batch = None
        if type(batch) is not list:
            return web.json_response({"error": "body must be a JSON array of readings"}, status=400)
        t1 = time.time_ns()

        now_ms = t0 // 1_000_000
        max_ts = now_ms + C.MAX_CLOCK_SKEW_MS
        trace_id, parent_id = parse_traceparent(request.headers.get("traceparent"))
        out: list[tuple[bytes, bytes]] = []
        rejected = 0
        device = ""
        first_ts = 0
        tmin, tmax = 1e9, -1e9
        door_any = 0
        fault_code = ""
        for r in batch:
            try:
                dev = r["device_id"]
                seq = r["seq"]
                ts = r["ts_ms"]
                temp = r["temp_c"]
                fault = r.get("fault") or ""
                if (
                    type(dev) is not str
                    or type(seq) is not int
                    or type(ts) is not int
                    or type(fault) is not str
                    or type(temp) not in (float, int)
                    or not 0 < len(dev) <= 32
                    or len(fault) > 32
                    or seq < 0
                    or not 0 < ts <= max_ts
                    or not -273.15 <= temp <= 1000.0
                ):
                    raise ValueError
                door = 1 if r.get("door_open") else 0
            except (KeyError, TypeError, ValueError, AttributeError):
                rejected += 1
                continue
            if not device:
                device, first_ts = dev, ts
            if temp < tmin:
                tmin = temp
            if temp > tmax:
                tmax = temp
            if door:
                door_any = 1
            if fault:
                fault_code = fault
            out.append(
                (
                    dev.encode(),
                    _dumps(
                        {
                            "device_id": dev,
                            "seq": seq,
                            "ts_ms": ts,
                            "temp_c": temp,
                            "door_open": door,
                            "fault": fault,
                            "ingest_ms": now_ms,
                            "trace_id": trace_id,
                        }
                    ),
                )
            )
        t2 = time.time_ns()

        send = self.router.send
        for key, value in out:
            send(C.TOPIC_READINGS, key, value, now_ms)
        route = self.router.state
        t3 = time.time_ns()

        self.requests += 1
        self.accepted += len(out)
        self.rejected += rejected
        if device:
            self._emit_trace(
                trace_id, parent_id, device, (t0, t1, t2, t3), len(out), rejected, len(body),
                first_ts, tmin, tmax, door_any, fault_code, route, now_ms,
            )  # fmt: skip
        status = 202 if out else 422
        return web.json_response(
            {"accepted": len(out), "rejected": rejected, "trace_id": trace_id}, status=status
        )

    def _emit_trace(
        self, trace_id, parent_id, device, times, accepted, rejected, nbytes,
        first_ts, tmin, tmax, door_any, fault_code, route, now_ms,
    ) -> None:  # fmt: skip
        t0, t1, t2, t3 = times
        root_id = secrets.token_hex(8)
        attrs = {
            "records": str(accepted),
            "bytes": str(nbytes),
            "reading_ts_ms": str(first_ts),
            "route": "kafka" if route == "direct" else "spool",
            "worker": str(self.worker),
        }
        if rejected:
            attrs["rejected"] = str(rejected)
        if door_any:
            attrs["door_open"] = "1"
        if fault_code:
            attrs["fault"] = fault_code
        kind = C.kind_of(device)
        if kind is not None and (tmin < kind.low or tmax > kind.high):
            attrs["excursion"] = "1"
            attrs["temp_min"] = f"{tmin:.2f}"
            attrs["temp_max"] = f"{tmax:.2f}"
        status = "error" if rejected else "ok"

        def span(name, start, end, parent, extra=None):
            return {
                "trace_id": trace_id,
                "span_id": root_id if parent is None else secrets.token_hex(8),
                "parent_id": parent_id if parent is None else parent,
                "service": "gateway",
                "name": name,
                "start_us": start // 1000,
                "duration_us": max((end - start) // 1000, 0),
                "status": status if parent is None else "ok",
                "device_id": device,
                "attrs": extra or {},
            }

        spans = [
            span("gateway.ingest", t0, t3, None, attrs),
            span("gateway.decode", t0, t1, root_id),
            span("gateway.validate", t1, t2, root_id),
            span("gateway.route", t2, t3, root_id, {"route": attrs["route"]}),
        ]
        self.router.send(C.TOPIC_SPANS, device.encode(), _dumps(spans), now_ms)

    async def faults(self, request: web.Request) -> web.Response:
        """Ground-truth annotations from fault-injection rigs (used to verify detection)."""
        try:
            events = orjson.loads(await request.read())
            if type(events) is dict:
                events = [events]
            now_ms = time.time_ns() // 1_000_000
            for e in events:
                row = {
                    "device_id": str(e["device_id"]),
                    "fault": str(e["fault"]),
                    "start_ms": int(e["start_ms"]),
                    "end_ms": int(e["end_ms"]),
                }
                self.router.send(C.TOPIC_FAULTS, row["device_id"].encode(), _dumps(row), now_ms)
        except (orjson.JSONDecodeError, KeyError, TypeError, ValueError):
            return web.json_response({"error": "invalid fault annotation"}, status=400)
        return web.json_response({"accepted": len(events)}, status=202)

    async def healthz(self, _request: web.Request) -> web.Response:
        return web.json_response({"status": "ok", "mode": self.router.state})

    async def metrics(self, _request: web.Request) -> web.Response:
        return web.json_response(self._snapshot())

    def _snapshot(self) -> dict:
        return {
            "worker": self.worker,
            "requests": self.requests,
            "accepted": self.accepted,
            "rejected": self.rejected,
            **self.router.snapshot(),
        }

    # -- lifecycle ------------------------------------------------------

    async def _publish_stats(self) -> None:
        """Once a second, publish per-worker deltas so the outage and replay are visible in Grafana."""
        while True:
            await asyncio.sleep(1.0)
            r = self.router
            cur = (self.requests, self.accepted, self.rejected, r.spooled, r.replayed)
            delta = [c - p for c, p in zip(cur, self._last, strict=True)]
            self._last = cur
            now_ms = time.time_ns() // 1_000_000
            row = {
                "ts_ms": now_ms,
                "worker": self.worker,
                "mode": r.state,
                "requests": delta[0],
                "accepted": delta[1],
                "rejected": delta[2],
                "spooled": delta[3],
                "replayed": delta[4],
                "spool_bytes": r.spool.backlog_bytes,
            }
            r.send(C.TOPIC_STATS, str(self.worker).encode(), _dumps(row), now_ms)

    def app(self) -> web.Application:
        app = web.Application(client_max_size=C.MAX_BODY_BYTES)
        app.router.add_post("/v1/readings", self.readings)
        app.router.add_post("/v1/faults", self.faults)
        app.router.add_get("/healthz", self.healthz)
        app.router.add_get("/metrics", self.metrics)

        async def background(_app):
            tasks = [asyncio.create_task(self.router.run()), asyncio.create_task(self._publish_stats())]
            yield
            for t in tasks:
                t.cancel()
            self.router.close()

        app.cleanup_ctx.append(background)
        return app


def _serve(worker: int) -> None:
    logging.basicConfig(level=logging.INFO, format=f"%(asctime)s gateway[{worker}] %(levelname)s %(message)s")
    try:
        import uvloop

        uvloop.install()
    except ImportError:
        pass
    web.run_app(
        Gateway(worker).app(),
        port=C.GATEWAY_PORT,
        reuse_port=True,
        access_log=None,
        print=None,
        backlog=1024,
    )


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s gateway %(levelname)s %(message)s")
    if C.GATEWAY_WORKERS <= 1:
        _serve(0)
        return
    procs = [multiprocessing.Process(target=_serve, args=(i,)) for i in range(C.GATEWAY_WORKERS)]
    for p in procs:
        p.start()
    log.info("listening on :%d with %d workers", C.GATEWAY_PORT, len(procs))

    def stop(*_):
        for p in procs:
            p.terminate()

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    for p in procs:
        p.join()


if __name__ == "__main__":
    main()
