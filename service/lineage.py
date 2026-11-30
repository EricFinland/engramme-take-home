"""Set-based lineage edits shared by the API (forgetting) and the worker (applying extractions).

Callers hold the user's advisory lock and an open transaction, so these never race each other.
Every function is a fixed number of round trips however many items it touches, which is what
lets the worker apply a whole batch of extractions in one short transaction.
"""

from __future__ import annotations

from typing import Iterable

import asyncpg

from memkit import core

from . import db


async def drop_edges(conn: asyncpg.Connection, user_id: str, edges: list[tuple[str, str, str]]) -> list[str]:
    """Deletes specific (source_id, item_id, fact_key) edges, one primary-key delete each, pipelined.
    Returns the fact keys affected."""
    if not edges:
        return []
    await conn.executemany(
        "DELETE FROM item_facts WHERE user_id = $1 AND source_id = $2 AND item_id = $3 AND fact_key = $4",
        [(user_id, s, i, k) for s, i, k in edges],
    )
    return sorted({k for _, _, k in edges})


async def drop_item(conn: asyncpg.Connection, user_id: str, source_id: str, item_id: str) -> list[str]:
    """Deletes every edge of one item. Returns the fact keys affected."""
    rows = await conn.fetch(
        "DELETE FROM item_facts WHERE user_id = $1 AND source_id = $2 AND item_id = $3 RETURNING fact_key",
        user_id, source_id, item_id,
    )
    return sorted({r["fact_key"] for r in rows})


async def add_edges(conn: asyncpg.Connection, user_id: str, edges: list[tuple[str, str, core.AtomicMemory]]) -> set[str]:
    """Adds (source_id, item_id, fact) edges, creating each atomic memory the first time any item
    states it. An existing memory is left untouched, so it keeps its ID. Returns the topics touched."""
    if not edges:
        return set()
    facts = {f.fact_key: f for _, _, f in edges}
    await conn.execute(
        """
        INSERT INTO atomics (user_id, fact_key, id, topic, text, embedding)
        SELECT $1, * FROM unnest($2::text[], $3::text[], $4::text[], $5::text[], $6::bytea[])
        ON CONFLICT (user_id, fact_key) DO NOTHING
        """,
        user_id,
        list(facts),
        [db.atomic_id(user_id, k) for k in facts],
        [f.topic for f in facts.values()],
        [f.text for f in facts.values()],
        [db.pack_vector(core.embed(f.text)) for f in facts.values()],
    )
    await conn.execute(
        """
        INSERT INTO item_facts (user_id, source_id, item_id, fact_key)
        SELECT $1, * FROM unnest($2::text[], $3::text[], $4::text[])
        ON CONFLICT DO NOTHING
        """,
        user_id, [s for s, _, _ in edges], [i for _, i, _ in edges], [f.fact_key for _, _, f in edges],
    )
    return {f.topic for f in facts.values()}


async def drop_orphans(conn: asyncpg.Connection, user_id: str, fact_keys: Iterable[str]) -> set[str]:
    """Deletes atomic memories that lost their last edge. Call after all edge changes in the
    transaction, so a fact moved from one item to another is never briefly deleted.
    Returns the topics of every fact key passed in, since their fact sets may have changed."""
    keys = sorted(set(fact_keys))
    if not keys:
        return set()
    rows = await conn.fetch("SELECT topic FROM atomics WHERE user_id = $1 AND fact_key = ANY($2::text[])", user_id, keys)
    await conn.execute(
        """
        DELETE FROM atomics WHERE user_id = $1 AND fact_key = ANY($2::text[])
          AND fact_key <> ALL(ARRAY(SELECT fact_key FROM item_facts WHERE user_id = $1 AND fact_key = ANY($2::text[])))
        """,
        user_id, keys,
    )
    return {r["topic"] for r in rows}
