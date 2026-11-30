"""Who gets the next model call. Pure data structures, no I/O, unit tested in tests/test_scheduler.py.

The shape is borrowed from FQ-CoDel, the Linux packet scheduler: work is split into lanes (one per
user and source, plus one per user for summaries), and lanes are served round robin, one task per
turn. A lane that just became active goes on the *sparse* list and is served before lanes that have
a backlog, which sit on the *bulk* list. So a live Gmail event never waits behind a 20,000-item
Drive backfill: it is served on the next free slot, while the backfill keeps its fair share.

Starvation guards:
- bulk lanes get at least one dispatch in every `bulk_share_every`, however many sparse lanes arrive;
- a lane is only "sparse" for one turn, after which it joins the bulk list if it still has work.
"""

from __future__ import annotations

import heapq
from collections import deque
from dataclasses import dataclass, field
from typing import Hashable

Lane = Hashable
Key = Hashable


@dataclass
class _LaneState:
    tasks: deque = field(default_factory=deque)
    listed: bool = False


class FairScheduler:
    def __init__(self, bulk_share_every: int = 4):
        self.bulk_share_every = max(1, bulk_share_every)
        self._lanes: dict[Lane, _LaneState] = {}
        self._sparse: deque[Lane] = deque()
        self._bulk: deque[Lane] = deque()
        self._queued: set[Key] = set()
        self._turn = 0

    def __len__(self) -> int:
        return len(self._queued)

    def __contains__(self, key: Key) -> bool:
        return key in self._queued

    def push(self, lane: Lane, key: Key) -> bool:
        """Queues a task. Returns False if the same key is already queued (dedupe)."""
        if key in self._queued:
            return False
        self._queued.add(key)
        state = self._lanes.setdefault(lane, _LaneState())
        state.tasks.append(key)
        if not state.listed:
            state.listed = True
            self._sparse.append(lane)
        return True

    def pop(self) -> tuple[Lane, Key] | None:
        self._turn += 1
        bulk_turn = self._turn % self.bulk_share_every == 0
        source = self._bulk if (self._bulk and (bulk_turn or not self._sparse)) else self._sparse
        if not source:
            return None
        lane = source.popleft()
        state = self._lanes[lane]
        key = state.tasks.popleft()
        self._queued.discard(key)
        if state.tasks:
            self._bulk.append(lane)
        else:
            del self._lanes[lane]
        return lane, key

    def depth(self) -> dict[str, int]:
        return {"queued": len(self._queued), "sparse_lanes": len(self._sparse), "bulk_lanes": len(self._bulk)}


class DelayQueue:
    """Tasks waiting for a retry backoff to pass."""

    def __init__(self) -> None:
        self._heap: list[tuple[float, int, Lane, Key]] = []
        self._seq = 0
        self._keys: set[Key] = set()

    def __contains__(self, key: Key) -> bool:
        return key in self._keys

    def __len__(self) -> int:
        return len(self._heap)

    def push(self, ready_at: float, lane: Lane, key: Key) -> None:
        if key in self._keys:
            return
        self._seq += 1
        self._keys.add(key)
        heapq.heappush(self._heap, (ready_at, self._seq, lane, key))

    def due(self, now: float) -> list[tuple[Lane, Key]]:
        out = []
        while self._heap and self._heap[0][0] <= now:
            _, _, lane, key = heapq.heappop(self._heap)
            self._keys.discard(key)
            out.append((lane, key))
        return out

    def next_ready(self) -> float | None:
        return self._heap[0][0] if self._heap else None


class Debouncer:
    """Coalesces bursts of changes to one key. A key fires once it has been quiet for `quiet_s`,
    or `max_wait_s` after its first change, whichever comes first. This is what stops a backfill
    from rebuilding the same summary on every item while still bounding how stale it can get."""

    def __init__(self, quiet_s: float, max_wait_s: float):
        self.quiet_s = quiet_s
        self.max_wait_s = max_wait_s
        self._pending: dict[Key, tuple[float, float]] = {}  # key -> (first change, fire at)
        self._heap: list[tuple[float, int, Key]] = []  # may hold outdated entries, skipped lazily
        self._seq = 0

    def __len__(self) -> int:
        return len(self._pending)

    def touch(self, key: Key, now: float, immediate: bool = False) -> None:
        first, _ = self._pending.get(key, (now, now))
        fire = now if immediate else min(now + self.quiet_s, first + self.max_wait_s)
        self._pending[key] = (first, fire)
        self._seq += 1
        heapq.heappush(self._heap, (fire, self._seq, key))

    def due(self, now: float) -> list[Key]:
        ready = []
        while self._heap and self._heap[0][0] <= now:
            fire, _, key = heapq.heappop(self._heap)
            current = self._pending.get(key)
            if current is not None and current[1] == fire:
                del self._pending[key]
                ready.append(key)
        return ready

    def next_ready(self) -> float | None:
        while self._heap:
            fire, _, key = self._heap[0]
            current = self._pending.get(key)
            if current is not None and current[1] == fire:
                return fire
            heapq.heappop(self._heap)  # outdated: the key was touched again or already fired
        return None
