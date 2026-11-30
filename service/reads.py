"""Read paths. Visibility is decided here, at read time, from live lineage edges.

A memory is shown only if what it says is still backed by a live item:
- an atomic memory needs at least one live edge, and its lineage lists only live items;
- a summary needs every fact it merged to be visible. If forgetting removed one of them, the
  summary is hidden until the worker rebuilds it, so its old text never leaks.

Visibility is one primary-key probe chain per memory (it stops at the first live backer), so its
cost follows the number of memories, not the number of items behind them. Lineage, which can list thousands of items for a popular fact, is
fetched only for the memories a response actually returns.

Lineage is never stored on the memory itself, so it can never go stale. Every request runs in one
repeatable-read snapshot, so a response is internally consistent.
"""

from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass

import asyncpg

from memkit import core

from . import db

# Shapes follow the rule in db.py: per-row LATERAL probes on full keys, never a join of two
# user-sized tables. $1 is the user; the last parameter is their disconnected source IDs.
_VISIBLE_ATOMICS = f"""
SELECT a.fact_key, a.id, a.topic, a.text, a.embedding FROM atomics a
CROSS JOIN LATERAL ({db.visible_probe("$2")}) v
WHERE a.user_id = $1
"""

_LINEAGE = f"""
SELECT f.fact_key, f.source_id, f.item_id FROM item_facts f
CROSS JOIN LATERAL ({db.live_probe("$3")}) live
WHERE f.user_id = $1 AND f.fact_key = ANY($2::text[])
"""

_ALL_LINEAGE = f"""
SELECT f.fact_key, f.source_id, f.item_id FROM item_facts f
CROSS JOIN LATERAL ({db.live_probe("$2")}) live
WHERE f.user_id = $1
"""


@dataclass
class Candidate:
    id: str
    kind: str
    topic: str
    text: str
    fact_keys: list[str]  # [own key] for an atomic, merged keys for a summary
    vector: object  # array('f')


async def _visible(conn: asyncpg.Connection, user_id: str, disc: list[str]) -> list[Candidate]:
    atomics = await conn.fetch(_VISIBLE_ATOMICS, user_id, disc)
    summaries = await conn.fetch("SELECT topic, id, text, fact_keys, embedding FROM summaries WHERE user_id = $1", user_id)
    visible = {a["fact_key"] for a in atomics}
    out = [Candidate(a["id"], "atomic", a["topic"], a["text"], [a["fact_key"]], db.unpack_vector(a["embedding"])) for a in atomics]
    for s in summaries:
        keys = list(s["fact_keys"])
        if len(keys) >= core.MIN_FACTS_PER_SUMMARY and all(k in visible for k in keys):
            out.append(Candidate(s["id"], "summary", s["topic"], s["text"], keys, db.unpack_vector(s["embedding"])))
    return out


async def _lineage(
    conn: asyncpg.Connection, user_id: str, fact_keys: set[str] | None, disc: list[str]
) -> dict[str, list[tuple[str, str]]]:
    if fact_keys is None:
        rows = await conn.fetch(_ALL_LINEAGE, user_id, disc)
    elif fact_keys:
        rows = await conn.fetch(_LINEAGE, user_id, sorted(fact_keys), disc)
    else:
        rows = []
    backers: dict[str, list[tuple[str, str]]] = defaultdict(list)
    for r in rows:
        backers[r["fact_key"]].append((r["source_id"], r["item_id"]))
    return backers


def _body(user_id: str, c: Candidate, backers: dict[str, list[tuple[str, str]]]) -> dict:
    if c.kind == "atomic":
        items = backers.get(c.fact_keys[0], [])
        return {
            "id": c.id, "kind": "atomic", "topic": c.topic, "text": c.text, "fact_key": c.fact_keys[0],
            "lineage": {"items": [{"source_id": s, "item_id": i} for s, i in items], "memories": []},
        }
    items = sorted({pair for k in c.fact_keys for pair in backers.get(k, [])})
    return {
        "id": c.id, "kind": "summary", "topic": c.topic, "text": c.text,
        "lineage": {
            "items": [{"source_id": s, "item_id": i} for s, i in items],
            "memories": [db.atomic_id(user_id, k) for k in c.fact_keys],
        },
    }


async def recall(pool: asyncpg.Pool, user_id: str, query: str, k: int) -> list[dict]:
    q = core.embed(query)
    async with pool.acquire() as conn, conn.transaction(isolation="repeatable_read", readonly=True):
        disc = await db.disconnected_sources(conn, user_id)
        candidates = await _visible(conn, user_id, disc)
        scored = sorted(
            ((sum(x * y for x, y in zip(q, c.vector)), c) for c in candidates), key=lambda t: (-t[0], t[1].id)
        )[:k]
        backers = await _lineage(conn, user_id, {key for _, c in scored for key in c.fact_keys}, disc)
    return [{**_body(user_id, c, backers), "score": round(score, 6)} for score, c in scored]


async def list_page(pool: asyncpg.Pool, user_id: str, limit: int, cursor: str | None) -> tuple[list[dict], str | None]:
    """Keyset pagination by memory ID, so pages stay correct while memories come and go."""
    async with pool.acquire() as conn, conn.transaction(isolation="repeatable_read", readonly=True):
        disc = await db.disconnected_sources(conn, user_id)
        candidates = sorted(await _visible(conn, user_id, disc), key=lambda c: c.id)
        if cursor:
            candidates = [c for c in candidates if c.id > cursor]
        page = candidates[:limit]
        more = len(candidates) > limit
        keys = {key for c in page for key in c.fact_keys}
        # One pass over the user's edges is cheaper than an ANY() filter once most facts are on the page.
        backers = await _lineage(conn, user_id, None if len(keys) > 200 else keys, disc)
    return [_body(user_id, c, backers) for c in page], (page[-1].id if more and page else None)


async def get_one(pool: asyncpg.Pool, user_id: str, memory_id: str) -> dict | None:
    async with pool.acquire() as conn, conn.transaction(isolation="repeatable_read", readonly=True):
        disc = await db.disconnected_sources(conn, user_id)
        found = next((c for c in await _visible(conn, user_id, disc) if c.id == memory_id), None)
        if found is None:
            return None
        backers = await _lineage(conn, user_id, set(found.fact_keys), disc)
    return _body(user_id, found, backers)
