"""The API's write paths. Each is one short transaction, so a 2xx means it is committed and durable."""

from __future__ import annotations

import asyncpg

from . import config, db, lineage

# One statement: accept the event only if it is newer than what we hold (and, under the permanent
# policy, only if the user has not forgotten the item), then wake the worker on commit.
_INGEST = f"""
WITH accepted AS (
    INSERT INTO items AS i (user_id, source_id, item_id, version, kind, content, content_hash)
    VALUES ($1, $2, $3, $4, $5, $6, $7)
    ON CONFLICT (user_id, source_id, item_id) DO UPDATE
        SET version = EXCLUDED.version, kind = EXCLUDED.kind, content = EXCLUDED.content,
            content_hash = EXCLUDED.content_hash, forgotten = false, updated_at = now()
        WHERE i.version < EXCLUDED.version AND (NOT i.forgotten OR $8)
    RETURNING i.user_id, i.source_id, i.item_id
)
SELECT pg_notify('{db.ITEMS_CHANNEL}', json_build_array(user_id, source_id, item_id)::text) FROM accepted
"""


async def ingest(pool: asyncpg.Pool, event: dict) -> bool:
    """Returns whether the event changed anything. Duplicates and stale versions are no-ops."""
    content = event.get("content") if event["kind"] == "upsert" else None
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            _INGEST,
            event["user_id"], event["source_id"], event["item_id"], event["version"], event["kind"],
            content, db.content_hash(content) if content is not None else None,
            config.REDELETE_POLICY == "newer_version_restores",
        )
    return row is not None


async def forget_item(pool: asyncpg.Pool, user_id: str, source_id: str, item_id: str) -> None:
    """The user's delete. Erases the content, drops the lineage edges and any memory only this item
    backed, and leaves a content-free tombstone so retries and backfills cannot bring it back.
    Summaries that included its facts are hidden by the read path until the worker rebuilds them."""
    async with pool.acquire() as conn, conn.transaction():
        await db.lock_user(conn, user_id)
        await conn.execute(
            """
            INSERT INTO items (user_id, source_id, item_id, version, kind, forgotten)
            VALUES ($1, $2, $3, 0, 'delete', true)
            ON CONFLICT (user_id, source_id, item_id) DO UPDATE
                SET forgotten = true, content = NULL, content_hash = NULL, applied_hash = NULL,
                    applied_version = items.version, updated_at = now()
            """,
            user_id, source_id, item_id,
        )
        topics = await lineage.drop_orphans(conn, user_id, await lineage.drop_item(conn, user_id, source_id, item_id))
        await db.notify_topics(conn, user_id, await db.bump_topics(conn, user_id, topics))


async def set_connected(pool: asyncpg.Pool, user_id: str, source_id: str, connected: bool) -> None:
    """Disconnect hides a source's items from every read at once; connect shows them again.
    Data is kept, so a reconnect backfill only re-acknowledges what we already hold."""
    async with pool.acquire() as conn, conn.transaction():
        await db.lock_user(conn, user_id)
        if connected:
            status = await conn.execute(
                "DELETE FROM disconnected_sources WHERE user_id = $1 AND source_id = $2", user_id, source_id
            )
            changed = status != "DELETE 0"
        else:
            status = await conn.execute(
                "INSERT INTO disconnected_sources VALUES ($1, $2) ON CONFLICT DO NOTHING", user_id, source_id
            )
            changed = status != "INSERT 0 0"
        if not changed:
            return
        rows = await conn.fetch(
            """
            SELECT DISTINCT topic FROM atomics
            WHERE user_id = $1 AND fact_key = ANY(ARRAY(
                SELECT DISTINCT fact_key FROM item_facts WHERE user_id = $1 AND source_id = $2
            ))
            """,
            user_id, source_id,
        )
        topics = await db.bump_topics(conn, user_id, (r["topic"] for r in rows))
        await db.notify_topics(conn, user_id, topics)
