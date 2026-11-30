"""Live demo for the video. Each step is one beat the brief asks to see.

    python tools/demo.py all            # every step in order, pausing between them
    python tools/demo.py remember       # or one step: remember, edit, backfill, forget, crash
    python tools/demo.py all --no-pause

Steps share one demo user, so run `remember` first if you run them one at a time.
Needs the stack running (`docker compose up -d`).
"""

from __future__ import annotations

import argparse
import json
import secrets
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "starter-kit"))
from harness_lib.checks import compare_user  # noqa: E402
from harness_lib.reference import Reference  # noqa: E402
from harness_lib.workload import Event  # noqa: E402

URL = "http://localhost:8080"
STATE = ROOT / "results" / "demo-user.txt"
BOLD, DIM, GREEN, RED, CYAN, YELLOW, END = "\033[1m", "\033[2m", "\033[32m", "\033[31m", "\033[36m", "\033[33m", "\033[0m"
PAUSE = True


# Plumbing

def http(method: str, path: str, body: dict | None = None) -> tuple[int, object]:
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(URL + path, data=data, method=method, headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=10) as r:
            return r.status, json.loads(r.read() or b"null")
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read() or b"null")


def q(s: str) -> str:
    return urllib.parse.quote(s, safe="")


def send(user: str, source: str, item: str, version: int, content: str | None) -> None:
    kind = "upsert" if content is not None else "delete"
    body = {"user_id": user, "source_id": source, "item_id": item, "version": version, "kind": kind,
            "occurred_at": "2026-11-30T12:00:00Z"}
    if content is not None:
        body["content"] = content
    status, _ = http("POST", "/v1/events", body)
    assert status < 300, status


def memories(user: str) -> list[dict]:
    out, cursor = [], None
    while True:
        page = http("GET", f"/v1/users/{q(user)}/memories" + (f"?cursor={q(cursor)}" if cursor else ""))[1]
        out += page["memories"]
        cursor = page["next_cursor"]
        if not cursor:
            return out


def recall(user: str, query: str, k: int = 5) -> list[dict]:
    return http("GET", f"/v1/users/{q(user)}/recall?q={q(query)}&k={k}")[1]["memories"]


def find(user: str, text: str) -> dict | None:
    return next((m for m in memories(user) if m["kind"] == "atomic" and m["text"] == text), None)


def summary(user: str, topic: str) -> dict | None:
    return next((m for m in memories(user) if m["kind"] == "summary" and m["topic"] == topic), None)


def wait_for(predicate, timeout: float = 30.0, interval: float = 0.1):
    started = time.monotonic()
    while time.monotonic() - started < timeout:
        value = predicate()
        if value:
            return value, time.monotonic() - started
        time.sleep(interval)
    raise SystemExit(f"{RED}timed out{END}")


def psql(sql: str) -> str:
    out = subprocess.run(["docker", "compose", "exec", "-T", "db", "psql", "-U", "postgres", "-At", "-c", sql],
                         cwd=ROOT, capture_output=True, text=True)
    return out.stdout.strip()


BACKLOG = "SELECT count(*) FROM items WHERE version > applied_version"


def title(text: str) -> None:
    print(f"\n{BOLD}{CYAN}== {text} =={END}")


def say(text: str) -> None:
    print(f"{DIM}# {text}{END}")


def show(memory: dict | None, label: str = "") -> None:
    if memory is None:
        print(f"  {RED}(not found){END} {label}")
        return
    kind = memory["kind"]
    items = ", ".join(f"{i['source_id']}/{i['item_id']}" for i in sorted(memory["lineage"]["items"], key=lambda i: (i["source_id"], i["item_id"])))
    print(f"  {YELLOW}{memory['id']}{END} {DIM}{kind}{END}  {memory['text']}")
    print(f"      {DIM}lineage:{END} {items}")
    if kind == "summary":
        print(f"      {DIM}merges {len(memory['lineage']['memories'])} atomic memories{END}")


def pause() -> None:
    if PAUSE:
        input(f"{DIM}[enter]{END}")


def user() -> str:
    if not STATE.exists():
        raise SystemExit("run `python tools/demo.py remember` first")
    return STATE.read_text().strip()


# Facts used throughout
LEAD = "Ana is leading the Atlas project."
DEADLINE = "The Atlas project deadline is March 3."
BUDGET_OLD = "The Atlas project budget is 120000 dollars."
BUDGET_NEW = "The Atlas project budget is 150000 dollars."
JOINED = "Ben joined the Atlas project."
HOTEL = "The hotel in Lisbon is booked for May 2."


# Steps

def remember() -> None:
    u = f"demo-{secrets.token_hex(3)}"
    STATE.parent.mkdir(exist_ok=True)
    STATE.write_text(u)
    title("Remembering: two sources, one fact")
    say(f"user {u}. The same fact arrives from Gmail and from Google Calendar.")
    send(u, "gmail", "email-17", 1, f"{LEAD} Thanks for the update.")
    send(u, "gcal", "invite-42", 1, f"Kickoff. {LEAD} {DEADLINE}")
    send(u, "gdrive", "doc-7", 1, f"{BUDGET_OLD} {JOINED} {DEADLINE} See the notes below.")
    send(u, "gcal", "invite-43", 1, HOTEL)
    (fact, elapsed) = wait_for(lambda: (m := find(u, LEAD)) and len(m["lineage"]["items"]) == 2 and m)
    print(f"{GREEN}derived in {elapsed:.2f}s{END}: one memory, both sources in its lineage")
    show(fact)
    say("4 Atlas facts now, so the topic gets a summary built from exactly those:")
    show(wait_for(lambda: summary(u, "project:atlas"))[0])


def edit() -> None:
    u = user()
    title("Edits propagate, unchanged facts keep their IDs")
    before = {m["text"]: m["id"] for m in memories(u) if m["kind"] == "atomic"}
    old_summary = summary(u, "project:atlas")
    say("doc-7 is edited upstream: the budget changes, Ben still joined.")
    send(u, "gdrive", "doc-7", 2, f"{BUDGET_NEW} {JOINED} {DEADLINE}")
    new_summary, elapsed = wait_for(lambda: (s := summary(u, "project:atlas")) and BUDGET_NEW in s["text"] and s)
    after = {m["text"]: m["id"] for m in memories(u) if m["kind"] == "atomic"}
    print(f"{GREEN}summary re-derived in {elapsed:.2f}s{END}")
    print(f"  before: {DIM}{old_summary['text']}{END}")
    print(f"  after:  {new_summary['text']}")
    for text in (JOINED, LEAD):
        same = before.get(text) == after.get(text)
        print(f"  {GREEN if same else RED}{'same ID' if same else 'ID CHANGED'}{END} {after.get(text)}  {text}")
    print(f"  {GREEN}gone{END}  {BUDGET_OLD}" if BUDGET_OLD not in after else f"  {RED}still there{END} {BUDGET_OLD}")


def backlog() -> int:
    return int(psql(BACKLOG) or 0)


def backfill(n: int = 8000) -> None:
    u = user()
    title(f"A live event during a {n:,}-item backfill")
    say(f"another source of this user replays {n:,} items, sent as fast as the API accepts them")
    facts = [f"The Delta project budget is {1000 + i} dollars." for i in range(n)]  # unique: nothing to reuse

    def blast() -> None:
        with ThreadPoolExecutor(32) as pool:
            list(pool.map(lambda i: send(u, "notion", f"page-{i}", 1, f"{facts[i]} Sent from my phone."), range(n)))

    sender = threading.Thread(target=blast)
    sender.start()
    wait_for(lambda: backlog() >= 3000, timeout=60, interval=0.5)
    print(f"  backlog right now: {backlog():,} items waiting for extraction")
    live = "Ana is flying to Lisbon on May 2."
    say("now one new email arrives")
    send(u, "gmail", "email-99", 1, f"{live} Let me know if this works.")
    acked = time.monotonic()
    wait_for(lambda: any(m["text"] == live for m in recall(u, live)), interval=0.05)
    print(f"{GREEN}recallable {time.monotonic() - acked:.2f}s after the 2xx{END}, while the backfill is still queued:")
    print(f"  backlog: {backlog():,} items still waiting")
    show(recall(u, live, k=1)[0])
    sender.join()


def forget() -> None:
    u = user()
    title("Forgetting")
    say("delete the Gmail copy of the shared fact: the Calendar invite still backs it")
    http("DELETE", f"/v1/users/{q(u)}/items/gmail/email-17")
    show(find(u, LEAD), "")
    say("now delete the Calendar invite too: the fact has no live source left")
    status, _ = http("DELETE", f"/v1/users/{q(u)}/items/gcal/invite-42")
    print(f"  DELETE returned {status}; the very next reads:")
    print(f"  memory: {'still there' if find(u, LEAD) else GREEN + 'gone' + END}")
    hits = [m for m in recall(u, LEAD, k=10) if LEAD in m["text"]]
    print(f"  recall for its exact text: {len(hits)} memories mention it{'' if hits else ' ' + GREEN + '(clean)' + END}")
    stale = summary(u, "project:atlas")
    print(f"  Atlas summary: {'still showing ' + RED + 'the old text' + END if stale and LEAD in stale['text'] else GREEN + 'hidden' + END + ' until it is rebuilt'}")
    s, elapsed = wait_for(lambda: (s := summary(u, "project:atlas")) and LEAD not in s["text"] and s)
    print(f"  {GREEN}summary re-derived from the 3 facts left, {elapsed:.2f}s later{END}:")
    show(s)
    say("on disk the item is a content-free tombstone:")
    print("  " + psql(f"SELECT source_id||'/'||item_id||' forgotten='||forgotten||' content='||coalesce(content,'NULL') FROM items WHERE user_id='{u}' AND item_id IN ('email-17','invite-42')").replace("\n", "\n  "))
    title("Reconnect: the deleted item stays forgotten")
    http("POST", f"/v1/users/{q(u)}/sources/gcal/disconnect", {})
    print(f"  disconnected gcal: its Lisbon hotel booking visible? {bool(find(u, HOTEL))}")
    http("POST", f"/v1/users/{q(u)}/sources/gcal/connect", {})
    print(f"  reconnected gcal: visible again? {bool(find(u, HOTEL))} (disconnecting is not forgetting)")
    say("the source replays its backfill, including the item the user deleted")
    send(u, "gcal", "invite-42", 1, f"Kickoff. {LEAD} {DEADLINE}")
    send(u, "gcal", "invite-43", 1, HOTEL)
    send(u, "gcal", "invite-42", 2, f"Kickoff moved. {LEAD} {DEADLINE}")  # even an edit upstream
    time.sleep(1.5)
    print(f"  after replay: deleted fact back? {RED + 'yes' + END if find(u, LEAD) else GREEN + 'no' + END}")


def crash(n: int = 1500) -> None:
    title("Failure: kill -9 mid-processing")
    if backlog():
        say(f"letting the previous step's {backlog():,}-item backlog finish first, so the kill hits only this step's work")
        wait_for(lambda: backlog() == 0, timeout=600, interval=2)
    u = f"crash-{secrets.token_hex(3)}"
    reference = Reference("permanent")
    shapes = [LEAD, DEADLINE, JOINED, "Ben is leading the Beacon project.", "The Beacon project deadline is May 2.",
              "Dana joined the Beacon project.", "The hotel in Oslo is booked for June 9.", "Eli is flying to Oslo on June 8."]
    events = []
    for i in range(n):
        unique = f"The Cobalt project budget is {1000 + i} dollars."  # every item needs its own extraction
        content = " ".join([unique] + [shapes[(i + j) % len(shapes)] for j in range(i % 3)])
        events.append(Event(u, ["gmail", "gcal", "gdrive"][i % 3], f"item-{i}", 1, "upsert", content, "2026-11-30T12:00:00Z"))
    with ThreadPoolExecutor(32) as pool:
        list(pool.map(lambda e: send(e.user_id, e.source_id, e.item_id, e.version, e.content), events))
    for e in events:
        reference.apply_event(e)
    print(f"  {n:,} events acknowledged; backlog: {backlog():,} items")
    say("SIGKILL the api and the worker now, in the middle of extraction")
    subprocess.run(["docker", "compose", "kill", "-s", "SIGKILL", "api", "worker"], cwd=ROOT, capture_output=True)
    print(f"  {RED}killed{END}. backlog frozen at {backlog():,} items; nothing in memory survived")
    subprocess.run(["docker", "compose", "up", "-d"], cwd=ROOT, capture_output=True)
    started = time.monotonic()
    wait_for(lambda: _healthy(), timeout=60, interval=0.2)
    print(f"  restarted, healthy after {time.monotonic() - started:.1f}s; the worker rescans what is behind and resumes")
    problems, elapsed = wait_for(lambda: not compare_user(u, reference.user_state(u), memories(u)) and ["ok"], timeout=60 + n / 50, interval=0.5)
    state = reference.user_state(u)
    print(f"{GREEN}converged {elapsed:.1f}s after restart{END}: matches the reference model exactly "
          f"({len(state.atomics)} atomic memories, {len(state.summaries)} summaries, lineage included)")


def _healthy() -> bool:
    try:
        return http("GET", "/v1/health")[0] == 200
    except OSError:
        return False


STEPS = {"remember": remember, "edit": edit, "backfill": backfill, "forget": forget, "crash": crash}


def main() -> None:
    global PAUSE
    parser = argparse.ArgumentParser()
    parser.add_argument("step", choices=[*STEPS, "all"])
    parser.add_argument("--no-pause", action="store_true")
    args = parser.parse_args()
    PAUSE = not args.no_pause
    steps = list(STEPS.values()) if args.step == "all" else [STEPS[args.step]]
    for i, step in enumerate(steps):
        step()
        if i < len(steps) - 1:
            pause()


if __name__ == "__main__":
    main()
