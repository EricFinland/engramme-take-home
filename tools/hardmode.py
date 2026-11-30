"""Harder versions of the public scenarios, plus a few the public harness does not have.

The graders' hidden scenarios are "harder versions" of the public ones, so this scales them up and
adds the races the brief calls out. Every scenario is still checked against the kit's own reference
model and leak tracker, so passing here means the same thing as passing the harness.

    python tools/hardmode.py                       # everything
    python tools/hardmode.py --only race,backfill  # a subset
    python tools/hardmode.py --config other.json   # e.g. to test newer_version_restores
"""

from __future__ import annotations

import argparse
import functools
import json
import random
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "starter-kit"))

from harness_lib import scenarios as S  # noqa: E402
from harness_lib.__main__ import print_result  # noqa: E402
from harness_lib.checks import LeakTracker  # noqa: E402
from harness_lib.procs import ProcessControl  # noqa: E402
from harness_lib.service import ServiceClient, SidecarClient  # noqa: E402
from harness_lib.workload import SOURCES  # noqa: E402
from memkit.sidecar import DEFAULT_CONFIG  # noqa: E402


def edit_delete_race(run: S.Run, n_users: int = 8, per_user: int = 40) -> None:
    """Edits and user deletes of the same items at the same moment, with retried duplicates.
    Under `permanent` the right answer does not depend on how they interleave: the delete wins."""
    users = run.users(n_users)
    pools = {u: run.workload.fact_pool(4, 6) for u in users}
    v1 = run.items(users, per_user, pools)
    run.send([run.workload.upsert(k, 1, f) for k, f in v1.items()])
    if not run.converge(users, "after first versions"):
        return
    targets = run.rng.sample(sorted(v1), len(v1) // 3)
    edits = [run.workload.upsert(k, v, run.workload.pick_facts(pools[k[0]])) for k in targets for v in (2, 3)]
    edits = [e for e in edits for _ in range(2)]
    run.rng.shuffle(edits)
    barrier = threading.Barrier(2)

    def editing() -> None:
        barrier.wait()
        run.send(edits, concurrency=16)

    def deleting() -> None:
        barrier.wait()
        with ThreadPoolExecutor(16) as pool:
            list(pool.map(lambda k: (run.service.user_delete(k), run.reference.user_delete(k)), targets))

    threads = [threading.Thread(target=S._capture, args=(run, fn)) for fn in (editing, deleting)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    # Every target is deleted; anything resent now must stay forgotten.
    run.send([e for e in edits if e.version == 3])
    run.converge(users, "after racing edits and deletes")


def disconnect_during_backfill(run: S.Run, items: int = 1500) -> None:
    """Disconnect a source while its backfill is still being extracted, keep sending events for it,
    delete some of its items while it is disconnected, then reconnect and replay everything."""
    user, other = run.users(2)
    pool = run.workload.fact_pool(5, 6)
    big = {run.workload.new_item_key(user, "gdrive"): run.workload.pick_facts(pool) for _ in range(items)}
    events = {k: run.workload.upsert(k, 1, f) for k, f in big.items()}
    side = {run.workload.new_item_key(u, "gmail"): run.workload.pick_facts(pool) for u in (user, other) for _ in range(30)}
    run.send([run.workload.upsert(k, 1, f) for k, f in side.items()])
    run.send(list(events.values()))
    run.service.disconnect(user, "gdrive")
    run.reference.disconnect(user, "gdrive")
    backers = {user: {a.text: set(a.items) for a in run.reference.user_state(user).atomics.values()}}
    tracker = LeakTracker(backers)
    tracker.forgotten(user, [(k[1], k[2]) for k in big])
    facts, items_ = tracker.snapshot(user)
    for leak in tracker.leaks(run.service.list_memories(user), facts, items_):
        run.problem(f"right after disconnect: {leak}")
    edited = run.rng.sample(sorted(big), 200)
    run.send([run.workload.upsert(k, 2, run.workload.pick_facts(pool)) for k in edited])
    for k in run.rng.sample(edited, 50):
        run.service.user_delete(k)
        run.reference.user_delete(k)
    run.converge([user, other], "while disconnected")
    run.service.connect(user, "gdrive")
    run.reference.connect(user, "gdrive")
    run.send(list(events.values()))  # the replay carries the old versions; edits and deletes must hold
    run.converge([user, other], "after reconnect")


def crash_during_backfill(run: S.Run, items: int = 2500) -> None:
    """SIGKILL the service repeatedly while a large backfill, edits and deletes are in progress."""
    reason = run.ctx.procs.unavailable_reason()
    if reason:
        run.problem(reason)
        return
    users = run.users(4)
    pools = {u: run.workload.fact_pool(5, 6) for u in users}
    keys = run.items(users, items // len(users), pools)
    sends = [run.workload.upsert(k, 1, f) for k, f in keys.items()]
    sends += [run.workload.upsert(k, 2, run.workload.pick_facts(pools[k[0]])) for k in run.rng.sample(sorted(keys), 400)]
    run.rng.shuffle(sends)
    to_delete = run.rng.sample(sorted(keys), 300)
    kills = [0]

    def killer() -> None:
        for _ in range(8):
            time.sleep(run.rng.uniform(1.0, 3.5))
            run.ctx.procs.kill()
            kills[0] += 1
            time.sleep(run.rng.uniform(0.1, 0.8))
            run.ctx.procs.start()

    thread = threading.Thread(target=killer)
    thread.start()
    try:
        run.send(sends, concurrency=24)
        with ThreadPoolExecutor(8) as pool:
            list(pool.map(lambda k: (run.service.user_delete(k), run.reference.user_delete(k)), to_delete))
    finally:
        thread.join()
    run.metrics["kills"] = str(kills[0])
    if not run.service.wait_healthy(120):
        run.problem("not healthy within 120s of the last restart")
        return
    run.converge(users, "after crashes", minimum_s=20.0)


HARD = {
    "dupes": functools.partial(S.dupes, n_users=30, per_user=100),
    "reorder": functools.partial(S.reorder, n_users=25, per_user=80),
    "backfill": functools.partial(S.backfill, backfill_items=20_000, live_events=40),
    "race": edit_delete_race,
    "disconnect-backfill": disconnect_during_backfill,
    "crash-backfill": crash_during_backfill,
}


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--only", help="comma-separated subset of: " + ",".join(HARD))
    parser.add_argument("--config", default=str(ROOT / "takehome.json"))
    parser.add_argument("--seed", type=int)
    parser.add_argument("--service-url", default="http://localhost:8080")
    parser.add_argument("--sidecar-url", default="http://localhost:7070")
    args = parser.parse_args()
    policy = json.loads(Path(args.config).read_text())["redelete_policy"]
    seed = args.seed if args.seed is not None else random.randrange(1, 1_000_000)
    ctx = S.Context(
        service=ServiceClient(args.service_url), sidecar=SidecarClient(args.sidecar_url),
        procs=ProcessControl(str(ROOT)), policy=policy, seed=seed,
        sidecar_defaults=dict(DEFAULT_CONFIG), log=print,
    )
    names = args.only.split(",") if args.only else list(HARD)
    print(f"hard mode, seed {seed}, redelete_policy {policy}")
    passed = 0
    for name in names:
        print(f"\nrunning {name} ...", flush=True)
        result = S.run_scenario(ctx, name, HARD[name])
        print_result(result)
        passed += result.passed
    print(f"\n{passed}/{len(names)} hard scenarios passed (seed {seed})")
    return 0 if passed == len(names) else 1


if __name__ == "__main__":
    sys.exit(main())
