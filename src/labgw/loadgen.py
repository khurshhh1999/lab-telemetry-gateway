"""Load generator: drives the gateway at a fixed record rate and reports what was acknowledged.

Every device posts a batch of readings on a fixed cadence, so the request
pattern matches real devices sampling at high frequency. Sequence numbers
start at ``seq_base`` (unique per run) which lets a run be verified for loss
and duplication in ClickHouse afterwards.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import multiprocessing
import random
import time

import aiohttp
import orjson

from . import config as C
from .simulator import fleet_ids


async def _device(session, url, device_id, per_post, period, seq_base, start, deadline, out, retry):
    kind = C.kind_of(device_id)
    rng = random.Random(device_id)
    seq = seq_base
    step_ms = period * 1000 / per_post
    next_at = start + rng.random() * period
    sent = acked = failed = 0
    while next_at < deadline:
        delay = next_at - time.monotonic()
        if delay > 0:
            await asyncio.sleep(delay)
        now_ms = time.time() * 1000
        temp = kind.setpoint + rng.uniform(-0.3, 0.3)
        body = orjson.dumps(
            [
                {
                    "device_id": device_id,
                    "seq": seq + i,
                    "ts_ms": int(now_ms - (per_post - 1 - i) * step_ms),
                    "temp_c": round(temp + 0.001 * i, 3),
                    "door_open": 0,
                    "fault": "",
                }
                for i in range(per_post)
            ]
        )
        seq += per_post
        sent += per_post
        ok = False
        for _ in range(retry):
            try:
                async with session.post(url, data=body) as resp:
                    await resp.read()
                    if resp.status == 202:
                        ok = True
                        break
            except (TimeoutError, aiohttp.ClientError):
                pass
            await asyncio.sleep(0.25)
        if ok:
            acked += per_post
        else:
            failed += per_post
        next_at += period
    out.append((sent, acked, failed))


async def _worker(args, devices, seq_base, start_wall):
    out: list[tuple[int, int, int]] = []
    conn = aiohttp.TCPConnector(limit=0)
    timeout = aiohttp.ClientTimeout(total=10)
    per_post = max(1, round(args.rate / args.devices * args.period))
    async with aiohttp.ClientSession(connector=conn, timeout=timeout,
                                     headers={"content-type": "application/json"}) as s:  # fmt: skip
        start = time.monotonic() + max(0.0, start_wall - time.time())
        deadline = start + args.duration
        await asyncio.gather(
            *[
                _device(s, f"{args.gateway}/v1/readings", d, per_post, args.period, seq_base, start,
                        deadline, out, args.retry)
                for d in devices
            ]
        )  # fmt: skip
    return [sum(col) for col in zip(*out, strict=True)]


def _worker_main(args, devices, seq_base, start_wall, queue):
    try:
        import uvloop

        uvloop.install()
    except ImportError:
        pass
    queue.put(asyncio.run(_worker(args, devices, seq_base, start_wall)))


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    p.add_argument("--gateway", default="http://localhost:8080")
    p.add_argument("--rate", type=int, default=10_000, help="target records per second")
    p.add_argument("--duration", type=float, default=30.0, help="seconds")
    p.add_argument("--devices", type=int, default=200)
    p.add_argument("--period", type=float, default=0.5, help="seconds between posts per device")
    p.add_argument("--procs", type=int, default=4)
    p.add_argument("--retry", type=int, default=20, help="attempts per batch before counting it failed")
    args = p.parse_args()

    ids = fleet_ids(args.devices)
    seq_base = int(time.time()) * 1_000_000_000
    start_wall = time.time() + 2.0
    queue: multiprocessing.Queue = multiprocessing.Queue()
    procs = [
        multiprocessing.Process(
            target=_worker_main, args=(args, ids[i :: args.procs], seq_base, start_wall, queue)
        )
        for i in range(args.procs)
    ]
    for proc in procs:
        proc.start()
    totals = [queue.get() for _ in procs]
    for proc in procs:
        proc.join()
    sent, acked, failed = (sum(col) for col in zip(*totals, strict=True))
    print(
        json.dumps(
            {
                "seq_base": seq_base,
                "start_ms": int(start_wall * 1000),
                "end_ms": int((start_wall + args.duration) * 1000),
                "duration_s": args.duration,
                "target_rate": args.rate,
                "sent": sent,
                "acked": acked,
                "failed": failed,
            }
        )
    )


if __name__ == "__main__":
    main()
