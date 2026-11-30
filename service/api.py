"""HTTP API. Run with `python -m service.api`.

The API never calls a model. Writes are one short transaction each; derivation happens in the worker.
"""

from __future__ import annotations

import json
import logging
import multiprocessing
import multiprocessing.connection

from aiohttp import web

from . import config, db, reads, runtime, writes

log = logging.getLogger("api")
POOL = web.AppKey("pool", object)
MAX_ID = 256


class BadRequest(Exception):
    pass


def _id(value: object, name: str) -> str:
    if not isinstance(value, str) or not value or len(value) > MAX_ID:
        raise BadRequest(f"`{name}` must be a non-empty string")
    return value


def _event(body: object) -> dict:
    if not isinstance(body, dict):
        raise BadRequest("body must be a JSON object")
    event = {name: _id(body.get(name), name) for name in ("user_id", "source_id", "item_id")}
    version = body.get("version")
    if not isinstance(version, int) or isinstance(version, bool) or not 1 <= version < 2**63:
        raise BadRequest("`version` must be a positive 64-bit integer")
    kind = body.get("kind")
    if kind not in ("upsert", "delete"):
        raise BadRequest("`kind` must be 'upsert' or 'delete'")
    if kind == "upsert" and not isinstance(body.get("content"), str):
        raise BadRequest("an upsert needs string `content`")
    return {**event, "version": version, "kind": kind, "content": body.get("content")}


def _int(request: web.Request, name: str, default: int, low: int, high: int) -> int:
    raw = request.query.get(name)
    if raw is None or raw == "":
        return default
    try:
        value = int(raw)
    except ValueError:
        raise BadRequest(f"`{name}` must be an integer") from None
    return max(low, min(high, value))


@web.middleware
async def errors(request: web.Request, handler):
    try:
        return await handler(request)
    except BadRequest as exc:
        return web.json_response({"error": str(exc)}, status=400)


async def post_event(request: web.Request) -> web.Response:
    try:
        body = await request.json()
    except json.JSONDecodeError:
        raise BadRequest("body is not valid JSON") from None
    changed = await writes.ingest(request.app[POOL], _event(body))
    return web.json_response({"accepted": True, "changed": changed}, status=202)


async def forget_item(request: web.Request) -> web.Response:
    m = request.match_info
    await writes.forget_item(request.app[POOL], m["user_id"], m["source_id"], m["item_id"])
    return web.json_response({"forgotten": True})


async def disconnect(request: web.Request) -> web.Response:
    m = request.match_info
    await writes.set_connected(request.app[POOL], m["user_id"], m["source_id"], connected=False)
    return web.json_response({"connected": False})


async def connect(request: web.Request) -> web.Response:
    m = request.match_info
    await writes.set_connected(request.app[POOL], m["user_id"], m["source_id"], connected=True)
    return web.json_response({"connected": True})


async def recall(request: web.Request) -> web.Response:
    k = _int(request, "k", 10, 1, 100)
    memories = await reads.recall(request.app[POOL], request.match_info["user_id"], request.query.get("q", ""), k)
    return web.json_response({"memories": memories})


async def list_memories(request: web.Request) -> web.Response:
    limit = _int(request, "limit", 500, 1, 1000)
    page, cursor = await reads.list_page(
        request.app[POOL], request.match_info["user_id"], limit, request.query.get("cursor") or None
    )
    return web.json_response({"memories": page, "next_cursor": cursor})


async def get_memory(request: web.Request) -> web.Response:
    m = request.match_info
    found = await reads.get_one(request.app[POOL], m["user_id"], m["memory_id"])
    if found is None:
        return web.json_response({"error": "memory not found"}, status=404)
    return web.json_response(found)


async def health(request: web.Request) -> web.Response:
    async with request.app[POOL].acquire() as conn:
        await conn.fetchval("SELECT 1")
    return web.json_response({"ok": True})


async def _lifecycle(app: web.Application):
    app[POOL] = await db.connect_pool(min_size=2, max_size=16, statement_timeout_s=10)
    yield
    await app[POOL].close()


def make_app() -> web.Application:
    app = web.Application(middlewares=[errors])
    app.cleanup_ctx.append(_lifecycle)
    u = "/v1/users/{user_id}"
    app.add_routes([
        web.post("/v1/events", post_event),
        web.delete(u + "/items/{source_id}/{item_id}", forget_item),
        web.post(u + "/sources/{source_id}/disconnect", disconnect),
        web.post(u + "/sources/{source_id}/connect", connect),
        web.get(u + "/recall", recall),
        web.get(u + "/memories", list_memories),
        web.get(u + "/memories/{memory_id}", get_memory),
        web.get("/v1/health", health),
    ])
    return app


def serve() -> None:
    runtime.install_fast_loop()
    web.run_app(make_app(), port=config.PORT, access_log=None, print=None, reuse_port=config.API_PROCESSES > 1)


def main() -> None:
    """Runs API_PROCESSES identical servers on one port (SO_REUSEPORT). The API is stateless, so
    reads scale across cores; if any process dies, the parent exits and the container restarts."""
    logging.basicConfig(level=logging.INFO, format="%(asctime)s api %(levelname)s %(message)s")
    log.info("redelete_policy=%s, %d processes", config.REDELETE_POLICY, config.API_PROCESSES)
    if config.API_PROCESSES <= 1:
        serve()
        return
    procs = [multiprocessing.Process(target=serve, daemon=True) for _ in range(config.API_PROCESSES)]
    for proc in procs:
        proc.start()
    multiprocessing.connection.wait([proc.sentinel for proc in procs])
    raise SystemExit("an api process exited")


if __name__ == "__main__":
    main()
