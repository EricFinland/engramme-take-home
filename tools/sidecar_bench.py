"""Measures the sidecar's own ceiling: N workers calling extract() back to back, nothing else.

This is the upper bound on extraction throughput for any service, so the worker's throughput
should be compared against this number, not against the theoretical 20 / mean latency.

    python tools/sidecar_bench.py --seconds 10 --concurrency 20
"""

from __future__ import annotations

import argparse
import asyncio
import time

import aiohttp


async def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--url", default="http://localhost:7070")
    parser.add_argument("--seconds", type=float, default=10)
    parser.add_argument("--concurrency", type=int, default=20)
    args = parser.parse_args()
    ok = failed = 0
    latencies: list[float] = []
    stop = time.monotonic() + args.seconds

    async def one(session: aiohttp.ClientSession) -> None:
        nonlocal ok, failed
        while time.monotonic() < stop:
            t = time.perf_counter()
            async with session.post(args.url + "/v1/extract", json={"content": "Ana joined the Atlas project."}) as r:
                await r.read()
                if r.status == 200:
                    ok += 1
                    latencies.append(time.perf_counter() - t)
                else:
                    failed += 1

    async with aiohttp.ClientSession(connector=aiohttp.TCPConnector(limit=0)) as session:
        await asyncio.gather(*(one(session) for _ in range(args.concurrency)))
    latencies.sort()
    mean = sum(latencies) / len(latencies) * 1000
    print(f"{ok / args.seconds:.0f} successful calls/s at concurrency {args.concurrency} "
          f"(mean latency {mean:.0f} ms, p95 {latencies[int(0.95 * len(latencies))] * 1000:.0f} ms, {failed} failed)")


if __name__ == "__main__":
    asyncio.run(main())
