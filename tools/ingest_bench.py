"""Measures raw ingest throughput: POST /v1/events as fast as N concurrent clients can.

    python tools/ingest_bench.py --events 5000 --concurrency 32
"""

from __future__ import annotations

import argparse
import asyncio
import random
import secrets
import time

import aiohttp

SENTENCES = [
    "Ana is leading the Atlas project.", "The Atlas project deadline is March 3.",
    "Ben joined the Beacon project.", "The hotel in Lisbon is booked for May 2.",
    "Thanks for the update.", "Sent from my phone.",
]


async def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--url", default="http://localhost:8080")
    parser.add_argument("--events", type=int, default=5000)
    parser.add_argument("--concurrency", type=int, default=32)
    parser.add_argument("--users", type=int, default=50)
    args = parser.parse_args()
    run = secrets.token_hex(3)
    queue: asyncio.Queue = asyncio.Queue()
    for n in range(args.events):
        queue.put_nowait({
            "user_id": f"bench-{run}-u{n % args.users}", "source_id": "gmail", "item_id": f"item-{n}",
            "version": 1, "kind": "upsert", "occurred_at": "2026-01-01T00:00:00Z",
            "content": " ".join(random.sample(SENTENCES, 3)),
        })
    latencies: list[float] = []

    async def client(session: aiohttp.ClientSession) -> None:
        while not queue.empty():
            body = queue.get_nowait()
            t = time.perf_counter()
            async with session.post(args.url + "/v1/events", json=body) as resp:
                await resp.read()
                assert resp.status < 300, resp.status
            latencies.append(time.perf_counter() - t)

    started = time.perf_counter()
    async with aiohttp.ClientSession(connector=aiohttp.TCPConnector(limit=args.concurrency)) as session:
        await asyncio.gather(*(client(session) for _ in range(args.concurrency)))
    elapsed = time.perf_counter() - started
    latencies.sort()
    pick = lambda p: latencies[min(len(latencies) - 1, int(p * len(latencies)))] * 1000
    print(f"{args.events} events in {elapsed:.1f}s = {args.events / elapsed:.0f} events/s "
          f"(p50 {pick(0.5):.1f} ms, p95 {pick(0.95):.1f} ms, p99 {pick(0.99):.1f} ms)")


if __name__ == "__main__":
    asyncio.run(main())
