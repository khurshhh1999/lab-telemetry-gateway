"""Fleet simulator: freezers, refrigerators and incubators with injectable faults.

Each device runs a small first-order thermal model and reports temperature,
door state and (when its controller notices) a fault code. Faults are
injected at random from a seeded generator, so a given ``--seed`` and
``--ticks`` always produces the same traffic.

Faults
------
``compressor_fail``  cold storage warms toward ambient; controller raises E21.
``heater_fail``      incubator cools toward ambient; controller raises E31.
``door_ajar``        door left open; temperature drifts.
``sensor_dropout``   the device stops reporting (a data gap).
``power_loss``       no reports and no cooling; E05 is raised on recovery.
"""

from __future__ import annotations

import argparse
import asyncio
import logging
import math
import random
import time
from dataclasses import dataclass

import aiohttp
import orjson

from . import config as C

log = logging.getLogger("labgw.simulator")

AMBIENT_C = 22.0
FLEET_MIX = (("ult", 0.30), ("frz", 0.25), ("ref", 0.20), ("inc", 0.25))
FAULT_CODES = {"compressor_fail": "E21", "heater_fail": "E31", "power_loss": "E05"}
SILENT_FAULTS = ("sensor_dropout", "power_loss")


def fleet_ids(n: int) -> list[str]:
    ids: list[str] = []
    for kind, share in FLEET_MIX:
        count = round(n * share)
        ids += [f"{kind}-{i:03d}" for i in range(1, count + 1)]
    return ids[:n]


@dataclass
class Fault:
    name: str
    start: float
    end: float


class Device:
    def __init__(self, device_id: str, rng: random.Random):
        self.id = device_id
        self.kind = C.kind_of(device_id)
        self.rng = rng
        self.temp = self.kind.setpoint + rng.gauss(0, 0.15)
        self.seq = 0
        self.door_until = 0.0
        self.fault: Fault | None = None
        self.recovering_until = 0.0

    def _fault_choices(self) -> list[str]:
        thermal = "heater_fail" if self.id.startswith("inc") else "compressor_fail"
        return [thermal, thermal, "door_ajar", "door_ajar", "sensor_dropout", "power_loss"]

    def step(self, now: float, dt: float, fault_rate_per_hour: float) -> tuple[dict | None, Fault | None]:
        """Advance the model by ``dt`` seconds. Returns (reading or None, newly-started fault or None)."""
        rng = self.rng
        started = None
        if self.fault and now >= self.fault.end:
            if self.fault.name == "power_loss":
                self.recovering_until = now + 10
            self.fault = None
        if self.fault is None and rng.random() < fault_rate_per_hour * dt / 3600:
            name = rng.choice(self._fault_choices())
            self.fault = started = Fault(name, now, now + rng.uniform(60, 300))
        if now >= self.door_until and rng.random() < 4 * dt / 3600:
            self.door_until = now + rng.uniform(5, 20)  # routine access

        fault = self.fault.name if self.fault else ""
        door = now < self.door_until or fault == "door_ajar"
        setpoint = self.kind.setpoint
        if fault in ("compressor_fail", "heater_fail", "power_loss"):
            target, tau = AMBIENT_C, 900.0
        elif door:
            target, tau = setpoint + 0.35 * (AMBIENT_C - setpoint), 240.0
        else:
            target, tau = setpoint, 90.0
        self.temp += (target - self.temp) * (1 - math.exp(-dt / tau)) + rng.gauss(0, 0.04)

        if fault in SILENT_FAULTS:
            return None, started
        code = ""
        if fault in FAULT_CODES and now - self.fault.start >= 15:
            code = FAULT_CODES[fault]
        elif now < self.recovering_until:
            code = FAULT_CODES["power_loss"]
        self.seq += 1
        reading = {
            "device_id": self.id,
            "seq": self.seq,
            "ts_ms": int(now * 1000),
            "temp_c": round(self.temp, 2),
            "door_open": int(door),
            "fault": code,
        }
        return reading, started


class Fleet:
    def __init__(self, n: int, seed: int, fault_rate_per_hour: float):
        self.devices = [Device(d, random.Random(f"{seed}:{d}")) for d in fleet_ids(n)]
        self.fault_rate = fault_rate_per_hour

    def tick(self, now: float, dt: float) -> tuple[list[dict], list[dict]]:
        readings, faults = [], []
        for d in self.devices:
            reading, fault = d.step(now, dt, self.fault_rate)
            if reading:
                readings.append(reading)
            if fault:
                faults.append(
                    {"device_id": d.id, "fault": fault.name,
                     "start_ms": int(fault.start * 1000), "end_ms": int(fault.end * 1000)}
                )  # fmt: skip
        return readings, faults


async def _post(session: aiohttp.ClientSession, url: str, payload) -> None:
    for attempt in range(5):
        try:
            async with session.post(url, data=orjson.dumps(payload)) as resp:
                await resp.read()
                if resp.status < 500:
                    return
        except aiohttp.ClientError:
            pass
        await asyncio.sleep(0.2 * (attempt + 1))
    log.warning("giving up on a report to %s", url)


async def run(args: argparse.Namespace) -> None:
    fleet = Fleet(args.devices, args.seed, args.fault_rate)
    realtime = args.ticks == 0
    # Finite runs are replayed as fast as possible, back-dated so they end "now".
    now = time.time() if realtime else (args.start or time.time() - args.ticks * args.interval)
    conn = aiohttp.TCPConnector(limit=args.concurrency)
    headers = {"content-type": "application/json"}
    async with aiohttp.ClientSession(connector=conn, headers=headers) as session:
        tick = 0
        log.info("simulating %d devices against %s", len(fleet.devices), args.gateway)
        while realtime or tick < args.ticks:
            started = time.monotonic()
            readings, faults = fleet.tick(now, args.interval)
            jobs = [_post(session, f"{args.gateway}/v1/readings", [r]) for r in readings]
            if faults:
                jobs.append(_post(session, f"{args.gateway}/v1/faults", faults))
                for f in faults:
                    log.info("injected %s on %s", f["fault"], f["device_id"])
            await asyncio.gather(*jobs)
            tick += 1
            now += args.interval
            if realtime:
                await asyncio.sleep(max(0.0, args.interval - (time.monotonic() - started)))
    log.info("done: %d ticks", tick)


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    p.add_argument("--gateway", default="http://localhost:8080")
    p.add_argument("--devices", type=int, default=200)
    p.add_argument("--interval", type=float, default=1.0, help="seconds between reports per device")
    p.add_argument("--fault-rate", type=float, default=0.5, help="injected faults per device-hour")
    p.add_argument("--seed", type=int, default=7)
    p.add_argument("--ticks", type=int, default=0, help="0 = run in real time forever")
    p.add_argument("--start", type=float, default=0.0, help="epoch seconds of the first tick (finite runs)")
    p.add_argument("--concurrency", type=int, default=64)
    args = p.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s simulator %(levelname)s %(message)s")
    asyncio.run(run(args))


if __name__ == "__main__":
    main()
