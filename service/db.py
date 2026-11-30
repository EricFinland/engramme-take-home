"""Connection pool, schema setup and the small helpers every write path shares."""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
from array import array
from pathlib import Path
from typing import Iterable

import asyncpg

from . import config

log = logging.getLogger(__name__)

ITEMS_CHANNEL = "mem_items"
TOPICS_CHANNEL = "mem_topics"

# Query shape rule: no statement joins two user-sized tables.
#
# Every harness run (and every new real user) starts with a user ID the planner's statistics have
# never seen, estimated at 1 row. At 1 row, scanning an index on just the `user_id` prefix and
# filtering afterwards looks as cheap as using the full key, and a join planned that way visits
# atomics x edges x items: we measured a 1.5 ms query taking over 200 s. So every access below is
# one of three shapes whose cost cannot depend on estimates:
#   - a single-table lookup on an index's full key (or key = ANY(array));
#   - a LATERAL (... LIMIT 1) probe per row: the LIMIT keeps Postgres from flattening it into a
#     join, so its outer references become constants and it runs as a full-key index lookup;
#   - ARRAY(subquery): evaluated once, up front, then used as key = ANY(...).


def live_probe(disconnected: str) -> str:
    """LATERAL body that yields a row iff edge `f`'s item is live: it exists upstream, the user has
    not forgotten it, and its source is connected. `disconnected` is the SQL parameter holding the
    user's disconnected source IDs. Every read decides visibility through this, which is what keeps
    reads clean before cleanup finishes."""
    return f"""
        SELECT 1 FROM items i
        WHERE i.user_id = f.user_id AND i.source_id = f.source_id AND i.item_id = f.item_id
          AND i.kind = 'upsert' AND NOT i.forgotten AND i.source_id <> ALL({disconnected}::text[])
        LIMIT 1"""


def visible_probe(disconnected: str) -> str:
    """LATERAL body that yields a row iff atomic memory `a` has at least one live edge."""
    return f"""
        SELECT 1 FROM item_facts f CROSS JOIN LATERAL ({live_probe(disconnected)}) live
        WHERE f.user_id = a.user_id AND f.fact_key = a.fact_key
        LIMIT 1"""


async def disconnected_sources(conn: asyncpg.Connection, user_id: str) -> list[str]:
    rows = await conn.fetch("SELECT source_id FROM disconnected_sources WHERE user_id = $1", user_id)
    return [r["source_id"] for r in rows]

_SCHEMA = (Path(__file__).parent / "schema.sql").read_text()
_MIGRATION_LOCK = 7_715_001


async def connect_pool(min_size: int = 2, max_size: int = 20, statement_timeout_s: float = 30) -> asyncpg.Pool:
    """Retries until Postgres accepts connections, then makes sure the schema exists.

    Two guards behind the query-shape rule above:
    - force_custom_plan: asyncpg prepares every query once per connection, and after five runs
      Postgres may switch it to a cached generic plan, which can outlive the statistics it was
      costed with. Custom plans see the actual parameters every time, for well under 1 ms.
    - statement_timeout: no single query may run long enough to stall the system. A worker
      transaction that hits it rolls back and is retried like any other transient failure."""
    settings = {
        "plan_cache_mode": "force_custom_plan",
        "statement_timeout": str(int(statement_timeout_s * 1000)),
        "idle_in_transaction_session_timeout": "60000",
    }
    delay = 0.2
    while True:
        try:
            pool = await asyncpg.create_pool(
                config.DATABASE_URL, min_size=min_size, max_size=max_size, server_settings=settings
            )
            break
        except (OSError, asyncpg.PostgresError) as exc:
            log.info("waiting for postgres: %s", exc)
            await asyncio.sleep(delay)
            delay = min(delay * 2, 2.0)
    async with pool.acquire() as conn:
        await conn.execute("SELECT pg_advisory_lock($1)", _MIGRATION_LOCK)
        try:
            await conn.execute(_SCHEMA)
        finally:
            await conn.execute("SELECT pg_advisory_unlock($1)", _MIGRATION_LOCK)
    return pool


async def lock_user(conn: asyncpg.Connection, user_id: str) -> None:
    """Serializes every derivation write for one user. Held only for short transactions, never
    across a model call, so it costs milliseconds while removing every lineage race."""
    await conn.execute("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))", user_id)


async def bump_topics(conn: asyncpg.Connection, user_id: str, topics: Iterable[str]) -> list[str]:
    """Marks topics as needing a summary check. Returns them, deduplicated."""
    topics = sorted(set(topics))
    if topics:
        await conn.execute(
            """
            INSERT INTO topics (user_id, topic) SELECT $1, unnest($2::text[])
            ON CONFLICT (user_id, topic) DO UPDATE SET gen = topics.gen + 1
            """,
            user_id,
            topics,
        )
    return topics


async def notify_topics(conn: asyncpg.Connection, user_id: str, topics: Iterable[str]) -> None:
    """Tells the worker about dirty topics. Delivered on commit, so never ahead of the data."""
    for topic in topics:
        await conn.execute("SELECT pg_notify($1, $2)", TOPICS_CHANNEL, json.dumps([user_id, topic]))


def atomic_id(user_id: str, fact_key: str) -> str:
    """Deterministic, so a fact keeps its ID across edits, retries and crashes by construction."""
    return "mem_" + hashlib.sha256(f"{user_id}\0{fact_key}".encode()).hexdigest()[:20]


def summary_id(user_id: str, topic: str) -> str:
    return "sum_" + hashlib.sha256(f"{user_id}\0{topic}".encode()).hexdigest()[:20]


def content_hash(content: str) -> str:
    return hashlib.sha256(content.encode("utf-8")).hexdigest()


def fact_set_hash(fact_keys: Iterable[str]) -> str:
    return hashlib.sha256("\n".join(sorted(fact_keys)).encode()).hexdigest()


def pack_vector(vector: list[float]) -> bytes:
    return array("f", vector).tobytes()


def unpack_vector(blob: bytes) -> array:
    vec = array("f")
    vec.frombytes(blob)
    return vec
