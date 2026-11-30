"""The brief's performance floor: 200,000 items across 500 users; ingest >= 200 events/s and
recall p95 < 150 ms. Uses the kit's own workload generator, so content looks like the harness's.

    python tools/loadtest.py                    # 500 users x 400 items
    python tools/loadtest.py --wait-drain       # also wait until everything is derived, then re-measure recall

Recall is sampled the whole time (k=10, a real fact as the query), from 4 concurrent clients.
"""

from __future__ import annotations

import argparse
import asyncio
import random
import secrets
import sys
import time
from pathlib import Path
from urllib.parse import quote

import aiohttp
import asyncpg

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "starter-kit"))
from harness_lib.workload import SOURCES, Workload  # noqa: E402


def pct(values: list[float], p: float) -> float:
    s = sorted(values)
    return s[min(len(s) - 1, int(p * len(s)))] if s else float("nan")


async def backlog(db: asyncpg.Connection) -> tuple[int, int]:
    items = await db.fetchval("SELECT count(*) FROM items WHERE version > applied_version")
    topics = await db.fetchval("SELECT count(*) FROM topics WHERE gen > built_gen")
    return items, topics


async def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--url", default="http://localhost:8080")
    parser.add_argument("--db", default="postgres://postgres:takehome@localhost:55432/postgres")
    parser.add_argument("--users", type=int, default=500)
    parser.add_argument("--items", type=int, default=400, help="per user")
    parser.add_argument("--concurrency", type=int, default=32)
    parser.add_argument("--wait-drain", action="store_true")
    args = parser.parse_args()

    rng = random.Random(7)
    wl = Workload(rng, f"load-{secrets.token_hex(2)}")
    users = [wl.user_id(i) for i in range(args.users)]
    pools = {u: wl.fact_pool(8, 6) for u in users}
    facts = {u: [f for topic in pools[u] for f in topic] for u in users}
    events = [
        wl.upsert(wl.new_item_key(u, rng.choice(SOURCES)), 1, wl.pick_facts(pools[u])).to_json()
        for _ in range(args.items) for u in users
    ]
    total = len(events)
    print(f"{total:,} events for {len(users)} users generated")

    queue: asyncio.Queue = asyncio.Queue()
    for e in events:
        queue.put_nowait(e)
    ingest_lat: list[float] = []
    recall_lat: dict[str, list[float]] = {"during ingest": [], "while deriving": [], "fully derived": []}
    phase = ["during ingest"]
    stop = asyncio.Event()

    async def sender(session: aiohttp.ClientSession) -> None:
        while not queue.empty():
            body = queue.get_nowait()
            for _ in range(20):
                t = time.perf_counter()
                try:
                    async with session.post(args.url + "/v1/events", json=body) as r:
                        await r.read()
                        if r.status < 300:
                            ingest_lat.append(time.perf_counter() - t)
                            break
                except aiohttp.ClientError:
                    pass
                await asyncio.sleep(0.1)

    async def recaller(session: aiohttp.ClientSession) -> None:
        while not stop.is_set():
            u = rng.choice(users[: max(1, args.users)])
            q = quote(rng.choice(facts[u]))
            t = time.perf_counter()
            async with session.get(f"{args.url}/v1/users/{quote(u)}/recall?q={q}&k=10") as r:
                await r.read()
            recall_lat[phase[0]].append(time.perf_counter() - t)
            await asyncio.sleep(0.02)

    db = await asyncpg.connect(args.db)
    async with aiohttp.ClientSession(connector=aiohttp.TCPConnector(limit=args.concurrency + 8)) as session:
        recallers = [asyncio.create_task(recaller(session)) for _ in range(4)]
        started = time.perf_counter()
        progress = asyncio.create_task(_progress(queue, total, started))
        await asyncio.gather(*(sender(session) for _ in range(args.concurrency)))
        elapsed = time.perf_counter() - started
        progress.cancel()
        print(f"\ningest: {total:,} events in {elapsed:.0f}s = {total / elapsed:.0f} events/s "
              f"(p50 {pct(ingest_lat, .5) * 1000:.1f} ms, p95 {pct(ingest_lat, .95) * 1000:.1f} ms, p99 {pct(ingest_lat, .99) * 1000:.1f} ms)")
        phase[0] = "while deriving"
        drain_start = time.perf_counter()
        while True:
            await asyncio.sleep(30 if args.wait_drain else 60)
            items, topics = await backlog(db)
            print(f"  +{time.perf_counter() - drain_start:.0f}s: {items:,} items and {topics:,} topics still to derive", flush=True)
            if not args.wait_drain or (items == 0 and topics == 0):
                break
        if args.wait_drain:
            print(f"fully derived {time.perf_counter() - started:.0f}s after the first event")
            phase[0] = "fully derived"
            await asyncio.sleep(60)
        stop.set()
        await asyncio.gather(*recallers)
    counts = await db.fetchrow(
        "SELECT (SELECT count(*) FROM atomics) a, (SELECT count(*) FROM summaries) s, (SELECT count(*) FROM item_facts) e, "
        "pg_size_pretty(pg_database_size('postgres')) size"
    )
    print(f"database: {counts['a']:,} atomic memories, {counts['s']:,} summaries, {counts['e']:,} lineage edges, {counts['size']}")
    for name, lat in recall_lat.items():
        if lat:
            print(f"recall {name}: {len(lat):,} requests, p50 {pct(lat, .5) * 1000:.1f} ms, "
                  f"p95 {pct(lat, .95) * 1000:.1f} ms, p99 {pct(lat, .99) * 1000:.1f} ms")
    await db.close()


async def _progress(queue: asyncio.Queue, total: int, started: float) -> None:
    while True:
        await asyncio.sleep(15)
        sent = total - queue.qsize()
        print(f"  {sent:,}/{total:,} sent, {sent / (time.perf_counter() - started):.0f} events/s", flush=True)


if __name__ == "__main__":
    asyncio.run(main())
