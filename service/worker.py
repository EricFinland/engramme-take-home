"""The derivation worker. Run with `python -m service.worker`.

It keeps the derived state caught up with `items`. The database says *what* is behind
(version > applied_version, gen > built_gen); LISTEN/NOTIFY only says *when* to look.
On start, and whenever the listener reconnects, it subscribes first and scans second, so no
change can fall between the two. Nothing about the queue needs to survive a crash.
"""

from __future__ import annotations

import asyncio
import collections
import json
import logging
import random
import time

import asyncpg

from . import config, db, derive, runtime
from .model import Invalid, ModelClient, Retryable
from .scheduler import DelayQueue, Debouncer, FairScheduler

log = logging.getLogger("worker")

SUMMARY_LANE = "#summaries"


def lane_of(key: tuple) -> tuple:
    # Items are laned per (user, source); summaries get one lane per user.
    return (key[1], key[2]) if key[0] == "item" else (key[1], SUMMARY_LANE)


class Worker:
    def __init__(self, pool: asyncpg.Pool, model: ModelClient):
        self.pool = pool
        self.model = model
        self.sched = FairScheduler(config.BULK_SHARE_EVERY)
        self.delays = DelayQueue()
        self.debounce = Debouncer(config.SUMMARY_QUIET_S, config.SUMMARY_MAX_WAIT_S)
        self.inflight: dict[tuple, asyncio.Task] = {}
        self.rerun: set[tuple] = set()
        self.attempts: dict[tuple, int] = {}
        self.wake = asyncio.Event()
        self.done = {"item": 0, "topic": 0}
        self.batcher = derive.ApplyBatcher(pool, self._on_topics)
        self.extractor = derive.Extractor(pool, model)
        self.item_backlog: collections.Counter[str] = collections.Counter()  # queued item tasks per user
        self.topic_since: dict[tuple, float] = {}  # topic key -> when it first became dirty

    # Intake

    def enqueue(self, key: tuple) -> None:
        if key in self.inflight:
            self.rerun.add(key)  # run once more after the current attempt, which may predate this change
        elif key not in self.delays:
            self._push(lane_of(key), key)
        self.wake.set()

    def _push(self, lane: tuple, key: tuple) -> None:
        if self.sched.push(lane, key) and key[0] == "item":
            self.item_backlog[key[1]] += 1

    def touch_topic(self, user_id: str, topic: str, immediate: bool = False) -> None:
        key, now = ("topic", user_id, topic), time.monotonic()
        self.topic_since.setdefault(key, now)
        self.debounce.touch(key, now, immediate)
        self.wake.set()

    def _summary_ready(self, key: tuple, now: float) -> bool:
        """A summary rebuilt while its user still has items queued will only change again, so it
        waits for the user's backlog to drain, for at most SUMMARY_BACKLOG_MAX_S. Users with no
        backlog are not affected. This keeps a 500-user backfill from spending a third of the
        model budget on summaries that are about to be replaced."""
        if self.item_backlog[key[1]] == 0:
            return True
        return now - self.topic_since.get(key, now) >= config.SUMMARY_BACKLOG_MAX_S

    def _on_topics(self, user_id: str, topics: set[str]) -> None:
        for topic in topics:
            self.touch_topic(user_id, topic)

    def _on_notify(self, _conn, _pid, channel: str, payload: str) -> None:
        try:
            parts = json.loads(payload)
        except json.JSONDecodeError:
            return
        if channel == db.ITEMS_CHANNEL:
            self.enqueue(("item", *parts))
        else:
            self.touch_topic(*parts)

    async def scan(self, startup: bool) -> None:
        """Finds every unfinished piece of work in the database."""
        async with self.pool.acquire() as conn:
            items = await conn.fetch(
                "SELECT user_id, source_id, item_id FROM items WHERE version > applied_version ORDER BY updated_at"
            )
            topics = await conn.fetch("SELECT user_id, topic FROM topics WHERE gen > built_gen")
        for r in items:
            self.enqueue(("item", r["user_id"], r["source_id"], r["item_id"]))
        for r in topics:
            key = ("topic", r["user_id"], r["topic"])
            if startup or not (key in self.inflight or key in self.sched or key in self.delays):
                self.touch_topic(r["user_id"], r["topic"], immediate=startup)
        if items or topics:
            log.info("scan found %d items and %d topics behind", len(items), len(topics))

    async def listen_forever(self) -> None:
        while True:
            try:
                conn = await asyncpg.connect(config.DATABASE_URL)
                await conn.add_listener(db.ITEMS_CHANNEL, self._on_notify)
                await conn.add_listener(db.TOPICS_CHANNEL, self._on_notify)
                await self.scan(startup=True)  # after subscribing, so nothing slips between
                while not conn.is_closed():
                    await asyncio.sleep(1.0)
            except (OSError, asyncpg.PostgresError) as exc:
                log.warning("listener lost: %s", exc)
            await asyncio.sleep(0.5)

    async def sweep_forever(self) -> None:
        """Belt and braces behind NOTIFY. Cheap: both queries use partial indexes of pending rows."""
        while True:
            await asyncio.sleep(config.SWEEP_INTERVAL_S)
            try:
                await self.scan(startup=False)
            except (OSError, asyncpg.PostgresError) as exc:
                log.warning("sweep failed: %s", exc)

    # Dispatch

    async def dispatch_forever(self) -> None:
        while True:
            self.wake.clear()
            now = time.monotonic()
            for key in self.debounce.due(now):
                if self._summary_ready(key, now):
                    self.topic_since.pop(key, None)
                    self.enqueue(key)
                else:
                    self.debounce.touch(key, now)  # look again after the quiet window
            for lane, key in self.delays.due(now):
                self._push(lane, key)
            # A few more tasks than model slots, so each slot is refilled the moment a call returns
            # instead of after that task's database work. Model calls still queue FIFO on the gate.
            while len(self.inflight) < self.model.limit.slots + config.TASK_OVERCOMMIT:
                picked = self.sched.pop()
                if picked is None:
                    break
                _, key = picked
                if key[0] == "item":
                    self.item_backlog[key[1]] -= 1
                    if not self.item_backlog[key[1]]:
                        del self.item_backlog[key[1]]
                self.inflight[key] = asyncio.create_task(self._run(key))
            deadlines = [t for t in (self.debounce.next_ready(), self.delays.next_ready()) if t is not None]
            timeout = max(0.005, min([0.5, *(t - now for t in deadlines)]))
            try:
                await asyncio.wait_for(self.wake.wait(), timeout)
            except asyncio.TimeoutError:
                pass

    async def _run(self, key: tuple) -> None:
        try:
            if key[0] == "item":
                _, user_id, source_id, item_id = key
                await derive.process_item(self.pool, self.extractor, self.batcher, user_id, source_id, item_id)
            else:
                _, user_id, topic = key
                if not await derive.rebuild_topic(self.pool, self.model, user_id, topic):
                    self.touch_topic(user_id, topic)  # its facts moved under us; settle, then retry
            self.done[key[0]] += 1
            self.attempts.pop(key, None)
        except (Retryable, Invalid, OSError, asyncpg.PostgresError) as exc:
            self._retry_later(key, exc)
        except Exception as exc:  # a bug must not kill the worker; the task is retried with backoff
            log.exception("unexpected failure on %s", key)
            self._retry_later(key, exc)
        finally:
            del self.inflight[key]
            if key in self.rerun:
                self.rerun.discard(key)
                self.enqueue(key)
            self.wake.set()

    def _retry_later(self, key: tuple, exc: Exception) -> None:
        n = self.attempts[key] = self.attempts.get(key, 0) + 1
        cap = 10.0 if isinstance(exc, Invalid) else 2.0
        delay = min(cap, 0.05 * 2 ** n) * random.uniform(0.5, 1.0)  # exponential backoff, jittered
        if n >= 5:
            log.warning("%s failed %d times, last: %s", key, n, exc)
        self.delays.push(time.monotonic() + delay, lane_of(key), key)

    async def report_forever(self) -> None:
        """One line every 5 s: backlog, throughput and where time goes."""
        last = (0, 0, 0.0, 0, 0.0)
        while True:
            await asyncio.sleep(5.0)
            m, b = self.model, self.batcher
            calls = m.stats["extract"] + m.stats["consolidate"]
            now = (calls, b.batches, m.call_ms, b.applied, b.commit_ms)
            d = [x - y for x, y in zip(now, last)]
            last = now
            if not (d[0] or d[1] or len(self.sched) or self.inflight):
                continue
            log.info(
                "queue=%d %s inflight=%d slots=%d | last 5s: %.0f items/s, %.0f model calls/s (%.0f ms avg), "
                "%d commits (%.1f items, %.0f ms avg) | delayed=%d debouncing=%d reused=%d totals=%s",
                len(self.sched), self.sched.depth(), len(self.inflight), m.limit.slots,
                d[3] / 5, d[0] / 5, d[2] / d[0] if d[0] else 0, d[1], d[3] / d[1] if d[1] else 0,
                d[4] / d[1] if d[1] else 0, len(self.delays), len(self.debounce), self.extractor.reused, m.stats,
            )


async def run() -> None:
    pool = await db.connect_pool(min_size=4, max_size=config.MODEL_CONCURRENCY + 8)
    model = ModelClient()
    await model.start()
    worker = Worker(pool, model)
    log.info("worker started, model concurrency %d", config.MODEL_CONCURRENCY)
    await asyncio.gather(
        worker.listen_forever(), worker.sweep_forever(), worker.dispatch_forever(), worker.report_forever()
    )


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s worker %(levelname)s %(message)s")
    runtime.install_fast_loop()
    asyncio.run(run())


if __name__ == "__main__":
    main()
