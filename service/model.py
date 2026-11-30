"""Async client for the memkit sidecar, plus the concurrency limit that keeps us under its rate limit.

The client classifies failures and never retries by itself: the worker owns retries, because only
it knows how to reschedule a task fairly instead of parking a model slot in a sleep.
"""

from __future__ import annotations

import asyncio
import collections
import time

import aiohttp

from memkit import core

from . import config


class Retryable(Exception):
    """429, 5xx, timeouts and connection errors. Safe to retry: both calls are pure functions."""


class RateLimited(Retryable):
    pass


class Invalid(Exception):
    """400. The same input will fail again."""


class AdaptiveLimit:
    """How many model calls may be in flight. Starts at the sidecar's limit of 20, halves its
    headroom on a 429 (which after a crash can come from calls our previous process left running),
    and climbs back one slot per few successes. Classic AIMD, as in TCP congestion control."""

    def __init__(self, ceiling: int):
        self.ceiling = ceiling
        self.value = float(ceiling)
        self._last_cut = 0.0

    @property
    def slots(self) -> int:
        return max(1, int(self.value))

    def on_success(self) -> None:
        self.value = min(float(self.ceiling), self.value + 0.25)

    def on_rate_limited(self) -> None:
        now = time.monotonic()
        if now - self._last_cut > 0.2:  # one cut per burst of 429s, not one per call
            self._last_cut = now
            self.value = max(1.0, self.value * 0.7)


class Gate:
    """A FIFO semaphore whose size follows AdaptiveLimit. Slots are held only for the HTTP call
    itself, so database work before and after a call never keeps the model idle."""

    def __init__(self, limit: AdaptiveLimit):
        self.limit = limit
        self.active = 0
        self._waiters: collections.deque[asyncio.Future] = collections.deque()

    async def __aenter__(self) -> None:
        if self.active < self.limit.slots and not self._waiters:
            self.active += 1
            return
        future = asyncio.get_running_loop().create_future()
        self._waiters.append(future)
        try:
            await future  # the releaser counted us in before waking us
        except asyncio.CancelledError:
            if future.done() and not future.cancelled():
                self._release()
            raise

    async def __aexit__(self, *exc) -> None:
        self._release()

    def _release(self) -> None:
        self.active -= 1
        while self._waiters and self.active < self.limit.slots:
            future = self._waiters.popleft()
            if not future.done():
                self.active += 1
                future.set_result(None)


class ModelClient:
    def __init__(self, base_url: str = config.MEMKIT_URL):
        self.base_url = base_url
        self.limit = AdaptiveLimit(config.MODEL_CONCURRENCY)
        self.gate = Gate(self.limit)
        self.stats = {"extract": 0, "consolidate": 0, "retryable": 0, "rate_limited": 0}
        self.call_ms = 0.0
        self._session: aiohttp.ClientSession | None = None

    async def start(self) -> None:
        self._session = aiohttp.ClientSession(
            timeout=aiohttp.ClientTimeout(total=config.MODEL_TIMEOUT_S),
            connector=aiohttp.TCPConnector(limit=0),
        )

    async def close(self) -> None:
        if self._session:
            await self._session.close()

    async def extract(self, content: str) -> list[core.AtomicMemory]:
        body = await self._post("/v1/extract", {"content": content}, "extract")
        return [core.AtomicMemory.from_dict(m) for m in body["memories"]]

    async def consolidate(self, facts: list[core.AtomicMemory]) -> str:
        body = await self._post("/v1/consolidate", {"memories": [f.to_dict() for f in facts]}, "consolidate")
        return body["summary"]["text"]

    async def _post(self, path: str, payload: dict, op: str) -> dict:
        assert self._session is not None
        async with self.gate:
            started = time.monotonic()
            try:
                async with self._session.post(self.base_url + path, json=payload) as resp:
                    if resp.status == 200:
                        body = await resp.json()
                        self.stats[op] += 1
                        self.call_ms += (time.monotonic() - started) * 1000
                        self.limit.on_success()
                        return body
                    text = await resp.text()
            except (aiohttp.ClientError, asyncio.TimeoutError, OSError) as exc:
                self.stats["retryable"] += 1
                raise Retryable(f"{op}: {type(exc).__name__}") from None
        if resp.status == 429:
            self.stats["rate_limited"] += 1
            self.limit.on_rate_limited()
            raise RateLimited(f"{op}: 429")
        if resp.status == 400:
            raise Invalid(f"{op}: {text[:200]}")
        self.stats["retryable"] += 1
        raise Retryable(f"{op}: {resp.status}")
