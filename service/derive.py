"""The two units of derivation work: bring one item's memories up to date, and rebuild one summary.

Both follow the same crash- and race-safe pattern:
1. read the current state (no locks held);
2. call the model if needed (no locks or connections held; this is the slow, flaky part);
3. commit in one short transaction under the user's lock, but only if the state the model saw is
   still the current state. Otherwise discard the result and go again.

So a slow call can never commit a stale result, a crash at any point leaves either the old state or
the new one, and since extract() and consolidate() are pure functions, retrying is always safe.

Item results are committed through ApplyBatcher: one committer per user, whose next transaction
applies every result that finished while the previous one was committing (group commit). Results
never queue on the user's lock holding database connections, and batches grow with load: at the
sidecar's ~120 calls/s they average about 1.2 items, under a burst up to MAX_BATCH.
"""

from __future__ import annotations

import asyncio
import time
from dataclasses import dataclass
from typing import Callable

import asyncpg

from memkit import core

from . import db, lineage
from .model import ModelClient, Retryable

MAX_RACES = 3
MAX_BATCH = 200


@dataclass(frozen=True)
class Extraction:
    source_id: str
    item_id: str
    version: int
    content_hash: str | None
    facts: list[core.AtomicMemory] | None  # None: same content as already applied


class ApplyBatcher:
    """Single-flight committer per user. Callers await their own result; whoever arrives while a
    commit is running joins the next batch."""

    def __init__(self, pool: asyncpg.Pool, on_topics: Callable[[str, set[str]], None]):
        self.pool = pool
        self.on_topics = on_topics
        self._pending: dict[str, list[tuple[Extraction, asyncio.Future]]] = {}
        self._running: set[str] = set()
        self.batches = 0
        self.applied = 0
        self.commit_ms = 0.0

    async def submit(self, user_id: str, extraction: Extraction) -> bool:
        future = asyncio.get_running_loop().create_future()
        self._pending.setdefault(user_id, []).append((extraction, future))
        if user_id not in self._running:
            self._running.add(user_id)
            asyncio.create_task(self._drain(user_id))
        return await future

    async def _drain(self, user_id: str) -> None:
        try:
            while self._pending.get(user_id):
                queue = self._pending.pop(user_id)
                batch, rest = queue[:MAX_BATCH], queue[MAX_BATCH:]
                if rest:
                    self._pending[user_id] = rest
                started = time.monotonic()
                try:
                    applied, topics = await apply_batch(self.pool, user_id, [e for e, _ in batch])
                except Exception as exc:  # the whole transaction rolled back; every caller retries
                    for _, future in batch:
                        if not future.done():
                            future.set_exception(exc)
                    continue
                self.batches += 1
                self.applied += sum(applied)
                self.commit_ms += (time.monotonic() - started) * 1000
                if topics:
                    self.on_topics(user_id, topics)
                for ok, (_, future) in zip(applied, batch):
                    if not future.done():
                        future.set_result(ok)
        finally:
            self._running.discard(user_id)


class Extractor:
    """extract() with two ways to skip the model, both exact because extract() is a pure function
    of the content:
    - another item of the same user already has this exact content applied: reuse its facts,
      read from its live lineage edges. There is no separate cache to keep consistent or to purge
      when the user forgets something; the "cache" is the user's own current data.
    - the same content is being extracted right now: wait for that call instead of making another.
    Reuse never crosses users."""

    def __init__(self, pool: asyncpg.Pool, model: ModelClient):
        self.pool = pool
        self.model = model
        self.reused = 0
        self._flights: dict[tuple[str, str], asyncio.Future] = {}

    async def facts(self, user_id: str, content_hash: str, content: str) -> list[core.AtomicMemory]:
        key = (user_id, content_hash)
        if key in self._flights:
            self.reused += 1
            return await asyncio.shield(self._flights[key])
        future = asyncio.get_running_loop().create_future()
        future.add_done_callback(lambda f: f.cancelled() or f.exception())  # mark errors as seen
        self._flights[key] = future
        try:
            found = await self._applied_elsewhere(user_id, content_hash)
            if found is None:
                found = await self.model.extract(content)
            else:
                self.reused += 1
            future.set_result(found)
            return found
        except BaseException as exc:
            future.set_exception(exc if isinstance(exc, Exception) else Retryable("cancelled"))
            raise
        finally:
            del self._flights[key]

    async def _applied_elsewhere(self, user_id: str, content_hash: str) -> list[core.AtomicMemory] | None:
        async with self.pool.acquire() as conn, conn.transaction(isolation="repeatable_read", readonly=True):
            donor = await conn.fetchrow(
                "SELECT source_id, item_id FROM items WHERE user_id = $1 AND applied_hash = $2 LIMIT 1",
                user_id, content_hash,
            )
            if donor is None:
                return None
            rows = await conn.fetch(
                """
                SELECT fact_key, topic, text FROM atomics
                WHERE user_id = $1 AND fact_key = ANY(ARRAY(
                    SELECT fact_key FROM item_facts WHERE user_id = $1 AND source_id = $2 AND item_id = $3
                ))
                """,
                user_id, donor["source_id"], donor["item_id"],
            )
        return [core.AtomicMemory(r["fact_key"], r["topic"], r["text"]) for r in rows]


async def process_item(
    pool: asyncpg.Pool, extractor: Extractor, batcher: ApplyBatcher, user_id: str, source_id: str, item_id: str
) -> None:
    """Makes the item's lineage edges match its newest version."""
    for _ in range(MAX_RACES):
        async with pool.acquire() as conn:
            row = await conn.fetchrow(
                """
                SELECT version, kind, content, content_hash, applied_version, applied_hash, forgotten
                FROM items WHERE user_id = $1 AND source_id = $2 AND item_id = $3
                """,
                user_id, source_id, item_id,
            )
        if row is None or row["version"] <= row["applied_version"]:
            return

        facts: list[core.AtomicMemory] | None
        if row["kind"] != "upsert" or row["forgotten"]:
            facts = []  # removed upstream: drop its edges, no model call
        elif row["content_hash"] == row["applied_hash"]:
            facts = None  # new version, same content: nothing to extract
        else:
            # Only the newest version is ever extracted; superseded versions are skipped for free.
            facts = await extractor.facts(user_id, row["content_hash"], row["content"])

        extraction = Extraction(source_id, item_id, row["version"], row["content_hash"], facts)
        if await batcher.submit(user_id, extraction):
            return
    raise Retryable("item kept changing while it was being extracted")


async def apply_batch(pool: asyncpg.Pool, user_id: str, batch: list[Extraction]) -> tuple[list[bool], set[str]]:
    """Applies extraction results for one user in one transaction. A result is applied only if its
    item is still at the version that was extracted. Returns per-result success and touched topics."""
    sources = [e.source_id for e in batch]
    items = [e.item_id for e in batch]
    async with pool.acquire() as conn, conn.transaction():
        await db.lock_user(conn, user_id)
        current = {
            (r["source_id"], r["item_id"]): r
            for r in await conn.fetch(
                """
                SELECT x.* FROM unnest($2::text[], $3::text[]) AS b(source_id, item_id)
                CROSS JOIN LATERAL (
                    SELECT i.source_id, i.item_id, i.version, i.forgotten FROM items i
                    WHERE i.user_id = $1 AND i.source_id = b.source_id AND i.item_id = b.item_id
                    FOR UPDATE
                ) x
                """,
                user_id, sources, items,
            )
        }
        existing: dict[tuple[str, str], set[str]] = {}
        for r in await conn.fetch(
            """
            SELECT x.* FROM unnest($2::text[], $3::text[]) AS b(source_id, item_id)
            CROSS JOIN LATERAL (
                SELECT f.source_id, f.item_id, f.fact_key FROM item_facts f
                WHERE f.user_id = $1 AND f.source_id = b.source_id AND f.item_id = b.item_id
                OFFSET 0
            ) x
            """,
            user_id, sources, items,
        ):
            existing.setdefault((r["source_id"], r["item_id"]), set()).add(r["fact_key"])

        applied: list[bool] = []
        stale: list[tuple[str, str, str]] = []
        fresh: list[tuple[str, str, core.AtomicMemory]] = []
        done: list[Extraction] = []
        for e in batch:
            key = (e.source_id, e.item_id)
            row = current.get(key)
            if row is None or row["version"] != e.version:
                applied.append(False)  # a newer version or a forget landed while we were extracting
                continue
            applied.append(True)
            done.append(e)
            if e.facts is None:
                continue
            desired = {} if row["forgotten"] else {f.fact_key: f for f in e.facts}
            have = existing.get(key, set())
            stale += [(e.source_id, e.item_id, k) for k in have - desired.keys()]
            fresh += [(e.source_id, e.item_id, desired[k]) for k in desired.keys() - have]

        removed = await lineage.drop_edges(conn, user_id, stale)
        topics = await lineage.add_edges(conn, user_id, fresh)
        topics |= await lineage.drop_orphans(conn, user_id, removed)
        if done:
            # One primary-key update per item, pipelined: no join for the planner to get wrong.
            await conn.executemany(
                """
                UPDATE items SET applied_version = $4,
                    -- a forget that landed mid-extraction erased the edges, so nothing is applied
                    applied_hash = CASE WHEN forgotten THEN NULL ELSE $5 END
                WHERE user_id = $1 AND source_id = $2 AND item_id = $3
                """,
                [(user_id, e.source_id, e.item_id, e.version, e.content_hash) for e in done],
            )
        await db.bump_topics(conn, user_id, topics)
        return applied, topics


_LIVE_FACTS = f"""
SELECT a.fact_key, a.topic, a.text FROM atomics a
CROSS JOIN LATERAL ({db.visible_probe("$3")}) v
WHERE a.user_id = $1 AND a.topic = $2
ORDER BY a.fact_key
"""


async def _live_facts(conn: asyncpg.Connection, user_id: str, topic: str) -> list[core.AtomicMemory]:
    rows = await conn.fetch(_LIVE_FACTS, user_id, topic, await db.disconnected_sources(conn, user_id))
    return [core.AtomicMemory(r["fact_key"], r["topic"], r["text"]) for r in rows]


async def rebuild_topic(pool: asyncpg.Pool, model: ModelClient, user_id: str, topic: str) -> bool:
    """Makes the topic's summary match its live facts. Returns False if the facts changed while the
    model was working, in which case the caller tries again after the debounce window."""
    async with pool.acquire() as conn:
        facts = await _live_facts(conn, user_id, topic)
        built_hash = await conn.fetchval(
            "SELECT fact_set_hash FROM summaries WHERE user_id = $1 AND topic = $2", user_id, topic
        )
    want_hash = db.fact_set_hash(f.fact_key for f in facts)
    text = None
    if len(facts) >= core.MIN_FACTS_PER_SUMMARY and want_hash != built_hash:
        text = await model.consolidate(facts)

    async with pool.acquire() as conn, conn.transaction():
        await db.lock_user(conn, user_id)
        now = await _live_facts(conn, user_id, topic)
        if db.fact_set_hash(f.fact_key for f in now) != want_hash:
            return False
        gen = await conn.fetchval(
            "SELECT gen FROM topics WHERE user_id = $1 AND topic = $2 FOR UPDATE", user_id, topic
        )
        if len(now) < core.MIN_FACTS_PER_SUMMARY:
            await conn.execute("DELETE FROM summaries WHERE user_id = $1 AND topic = $2", user_id, topic)
        elif text is not None:
            await conn.execute(
                """
                INSERT INTO summaries (user_id, topic, id, text, fact_keys, fact_set_hash, embedding)
                VALUES ($1, $2, $3, $4, $5, $6, $7)
                ON CONFLICT (user_id, topic) DO UPDATE SET text = EXCLUDED.text, fact_keys = EXCLUDED.fact_keys,
                    fact_set_hash = EXCLUDED.fact_set_hash, embedding = EXCLUDED.embedding
                """,
                user_id, topic, db.summary_id(user_id, topic), text, [f.fact_key for f in now], want_hash,
                db.pack_vector(core.embed(text)),
            )
        if gen is not None:
            await conn.execute(
                "UPDATE topics SET built_gen = $3 WHERE user_id = $1 AND topic = $2", user_id, topic, gen
            )
        return True
