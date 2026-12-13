# Engramme take-home: memory service

**Video walkthrough:** [demo video (Google Drive)](https://drive.google.com/file/d/1QIo9TWjAnR17zCu9UkFh6nfeF2jbLUwC/view?usp=sharing)

A service that turns source items into atomic and summary memories and keeps them accurate while items are retried, reordered, edited, deleted, disconnected, backfilled, and while its processes are being `kill -9`ed. Part 2 (statistics) is in [STATISTICS.md](STATISTICS.md).

```bash
docker compose up -d --build
python starter-kit/harness run --scenario all
```

## Results

| Check | Result |
|---|---|
| Public harness, all 8 scenarios | **8/8**, on every one of 9 full runs, including from a freshly wiped database |
| Hard mode: 10x the public scenarios, a 20,000-item backfill, edit-vs-delete races, disconnect mid-backfill, 8 SIGKILLs during a backfill | **6/6** |
| The same suites under `redelete_policy: newer_version_restores` | **8/8** public, **5/5** hard |
| Ingest throughput (floor: 200 events/s) | **1,681 events/s** sustained over 200,000 events, p95 22 ms |
| Recall p95 with 200,000 items across 500 users (floor: 150 ms) | **6.4 ms** fully derived; 4.5 ms during ingest, 6.0 ms while the backlog drains |
| Live event recallable during a 20,000-item backfill (limit: 5 s p95) | **0.56 s** p95 |
| Extraction throughput vs. the sidecar's own measured ceiling (about 120 calls/s) | **117 calls/s** (97.5%), plus 16% of items needing no call at all |
| `429`s from the sidecar, across 94 logged scenario runs | **0** |

How each number was measured is under [Measurements](#measurements).

## Design in one paragraph

Postgres holds the truth. `items` is the only primary data; everything else is derived from it. Each item row says what is behind (`version > applied_version`), and each topic row says whether its summary is behind (`gen > built_gen`). A worker keeps catching up whatever is behind: it calls `extract()`, then commits the result only if the item is still at the version it extracted. There is no job queue to lose, duplicate or replay, so crash recovery is the same code path as normal operation. Reads decide visibility at read time from live lineage edges, so a delete is clean the moment it returns, and summaries that contain forgotten text are hidden until they are rebuilt.

```mermaid
flowchart LR
    src["Sources and users"] -->|"events, deletes, connect/disconnect"| api
    subgraph app["Killed and restarted by the harness"]
        api["api<br/>one short transaction per write<br/>never calls a model"]
        worker["worker<br/>fair scheduler, model gate,<br/>group commit"]
    end
    api -->|"commit + NOTIFY"| pg[("Postgres<br/>persistent")]
    pg -->|"LISTEN, then scan"| worker
    worker <-->|"extract / consolidate<br/>at most 20 in flight"| memkit["memkit sidecar<br/>persistent"]
    worker -->|"batched commits"| pg
    api -->|"recall, memories:<br/>visibility at read time"| pg
```

## Data model and lineage

| Table | One row per | Role |
|---|---|---|
| `items` | source item, ever | Newest accepted version and content. `applied_version` / `applied_hash` record what is reflected in lineage. Doubles as the tombstone (`forgotten = true`, content erased). |
| `item_facts` | (item, fact_key) | **The only place lineage lives.** Indexed both ways: item to facts (edits, deletes) and fact to items (visibility, recall). |
| `atomics` | (user, fact_key) | Text, topic, embedding. Exists while at least one edge does. |
| `summaries` | (user, topic) | Text, embedding, and the exact `fact_keys` it was built from. |
| `topics` | (user, topic) | `gen` bumps when the topic's fact set may have changed; `built_gen` records what the summary reflects. |
| `disconnected_sources` | (user, source) | Hides a source's items from reads. |

- **Memory IDs are deterministic:** `mem_` + hash(user, fact_key). An atomic memory keeps its ID across edits, retries, crashes and reprocessing by construction, not by bookkeeping. Summaries likewise use hash(user, topic).
- **Lineage is never stored on a memory.** A memory's `lineage.items` is computed at read time from live edges, and a summary's lineage is the union over its member facts. It cannot go stale because there is no copy to update.
- **Finding what an edit or delete affects** is an index lookup: item to its fact keys to their topics. Nothing scans.

## What a 2xx promises

Every write is a single short Postgres transaction, committed with `fsync` before the response is sent. The API never calls a model, so a write's latency does not depend on the sidecar.

| Write | Committed before the 2xx |
|---|---|
| `POST /v1/events` | The item row, if this version is newer than what we hold (one `INSERT ... ON CONFLICT ... WHERE version <`). Duplicates and stale versions are no-ops and still return 2xx. A `NOTIFY` to the worker is part of the same commit. |
| `DELETE .../items/...` | Content erased, tombstone set, the item's lineage edges dropped, memories only it backed deleted, affected topics marked dirty. |
| `.../disconnect`, `.../connect` | The source's visibility flips, affected topics are marked dirty. |

So after a 2xx: the write survives an immediate `SIGKILL`, and for forgets, every later read is already clean.

## Remembering

**Ingest is idempotent and ordered** because the version check is inside the upsert's `WHERE` clause: an event at or below the stored version cannot change anything, however it is duplicated, reordered or retried. An upstream `delete` is stored as a version like any other.

**One fact, one memory.** `extract()` gives the same `fact_key` for the same fact in any item, and `atomics` has primary key (user, fact_key). A second item stating the fact only adds an edge.

**Edits.** The worker extracts the item's newest content and diffs the new fact keys against the item's current edges: stale edges go, new edges come, untouched edges stay, and so do their memories and IDs.

**Model calls it never makes.** `extract()` is a pure function of the content, so four kinds of work skip it:
- superseded versions: the worker always reads the newest version, so a burst of edits costs one call;
- a new version with the same content as the applied one (`content_hash == applied_hash`);
- content that another item of the same user already has applied: its facts are read from that item's lineage edges. This is a cache with nothing to keep consistent and nothing to purge on forget, because the "cache" is the user's own live data. It never crosses users. In the kit's own workload about 16% of a backfill is byte-identical content (repeated templates, forwarded mail), and this cut a 20,000-item backfill from 20,040 calls to 16,731;
- the same content being extracted right now: the second task waits for the first call (single-flight).

**Summaries** are rebuilt per topic when `gen > built_gen`:
1. read the topic's live facts; if fewer than 3, delete the summary (no model call);
2. if their hash equals the existing summary's `fact_set_hash`, just mark it built (no model call);
3. otherwise call `consolidate()`, then commit only if the live fact set is still the one that was consolidated.

Rebuilds are **debounced**: a topic fires once it has been quiet for 300 ms, and at most 2 s after its first change. And while the user still has items queued, their summaries wait for that backlog to drain, for at most 10 s: a summary built mid-backfill is about to be replaced anyway. Users with no backlog are unaffected. In a 500-user backfill this stopped summaries from taking a third of the model budget.

## Forgetting

**Clean reads before cleanup finishes.** Every read decides visibility with one predicate: an item is live if it exists upstream, is not forgotten, and its source is connected. An atomic memory is visible only with at least one live edge, and a summary only if *every* fact it merged is visible. If forgetting removed one of its facts, the summary is hidden until the worker rebuilds it, so its old text never appears in a response. All of a request's queries run in one repeatable-read snapshot.

Visibility is a chain of primary-key probes per memory that stops at the first live backer, so it costs the same whether a fact has 1 backer or 1,000. Lineage, which can list thousands of items, is fetched only for the memories a response returns.

**User delete** erases the content in the same transaction (privacy: forgetting is not just hiding) and keeps a content-free tombstone row. Memories still backed by another live item stay, with the forgotten item gone from their lineage, because lineage is computed from live edges.

**Forgotten items stay forgotten.** I declare `redelete_policy: permanent`. The tombstone blocks every later event for that item, so neither retries nor reconnect backfills nor newer upstream versions can bring it back. Tombstones are kept forever: a reconnect can replay an item at any time, and a tombstone is a few dozen bytes with no content. The other policy is implemented too (one flag in the upsert) and passes the same suites.

**Disconnect is not forget.** Disconnect sets a flag that hides the source from every read immediately; the data is kept. Connect clears the flag and the source's memories reappear. The replayed backfill carries versions we already hold, so it is acknowledged without any model calls. Items the user deleted stay tombstoned.

## Scheduling under the rate limit

`extract()` and `consolidate()` share 20 concurrent calls. Three mechanisms decide who gets them:

1. **Fair lanes (the FQ-CoDel idea from Linux packet scheduling).** Work is split into lanes: one per (user, source) for items, one per user for summaries. Lanes are served round robin, one task per turn. A lane that just became active is served from a *sparse* list ahead of lanes with a backlog, so **a live Gmail event never waits behind a 20,000-item Drive backfill**: it gets the next free slot. Backlogged lanes still get at least one dispatch in every four, so nothing starves; summaries have their own lane, so they cannot be starved by items. [Unit tests](tests/test_scheduler.py) pin all three properties.
2. **A FIFO gate held only for the HTTP call.** Tasks do their database reads and commits outside the gate, so a model slot is never idle while a task commits.
3. **AIMD on 429s.** The gate's size starts at 20, shrinks by 30% on a burst of 429s and climbs back on success, like TCP congestion control. Normally we never see a 429 (we never exceed 20). After a crash, though, calls from the killed process can still be running in the sidecar, and this is what absorbs them.

Retries (503, 429, timeouts) go back through the scheduler with jittered exponential backoff, rather than sleeping inside a slot.

**Group commit.** Each user has one committer. Results that finish while a commit is running join the next one, applied with set-based SQL (a fixed number of round trips per batch). Without this, a single user's backfill serialized on that user's lock at about 8 round trips per item and capped extraction near 110/s; with it, commits take about 3 ms and throughput sits at the sidecar's ceiling.

## Retries, crashes and stale results

- **Model calls are safe to retry** because `extract()` and `consolidate()` are pure functions of their input.
- **A slow call cannot commit a stale result:** every commit re-checks, under the user's lock, that the item is still at the version that was extracted (or that the topic's live fact set is still the one consolidated). If not, the result is discarded and the task runs again against the newest state.
- **No half-derived memory:** every derivation step is one transaction. A crash leaves the old state or the new one.
- **Recovery:** on start, the worker subscribes to `NOTIFY` *first* and scans for unfinished work *second*, so nothing can slip between the two. The same scan runs every 15 s as a safety net, using partial indexes that only contain unfinished rows. There is no in-memory state that matters after a crash.
- **Concurrency:** derivation writes for one user are serialized by a transaction-scoped advisory lock held for milliseconds and never across a model call. Ingest takes only a row lock. An edit and a delete of the same item at the same moment serialize on that row, and under the `permanent` policy the outcome does not depend on their order: the delete wins.

## Process and storage layout

Postgres, plus two services from one image: `api` (aiohttp, asyncpg; 4 processes sharing the port via `SO_REUSEPORT`, since it is stateless) and `worker` (one process). They are split so derivation work never competes with reads for an event loop, and so either can crash alone. Postgres and the sidecar carry `takehome.persistent=true`; the api and worker are the ones the harness kills.

**Query shapes are part of the design.** No statement joins two user-sized tables; every access is a full-key index lookup, a `LATERAL (... LIMIT 1)` primary-key probe, or an `ARRAY(...)` lookup, so no statistics estimate can make a query quadratic (note 5 under [Engineering notes](#engineering-notes-what-measuring-changed) is why). As guards, every connection has a statement timeout (10 s API, 30 s worker) and uses custom plans, and Postgres logs the plan of anything slower than 1 s.

## Decisions and tradeoffs

| Question | Choice | Why, and what it costs |
|---|---|---|
| Scheduling | Fair lanes, sparse before bulk, bulk guaranteed 1 in 4 | Live events and small users go first without starving backfills. A truly huge number of simultaneous new lanes would slow bulk lanes to 25% of capacity, by design. |
| Incremental consolidation | Debounce (quiet 300 ms, cap 2 s), deferred up to 10 s while the user has a backlog, plus a fact-set hash check | Bursts cost one rebuild; unchanged sets cost none. Summaries can lag their facts by about 2 s (10 s mid-backfill), but are never wrong: a summary missing a new fact is shown, one containing a forgotten fact is hidden. |
| Delete, then newer version | `permanent` | The user said forget. It is also the only policy that commutes with a concurrent edit: under `newer_version_restores`, an edit racing a delete has two valid outcomes depending on which commits first. |
| Clean reads | Filter at read time, erase synchronously, rebuild summaries in the background | Deletes cost the same for 1 item or a 20,000-item source. Reads pay a few primary-key probes per memory on every request (cheap here; see 100x below). |
| Lineage and tombstones | Edge table indexed both ways; tombstone is the item row itself, content erased, kept forever | No separate tombstone store to keep consistent. The cost is one small row per forgotten item, forever. |
| Retries and crashes | Level-triggered reconciliation; version-checked commits | No job queue to lose. The cost is that work discovery needs a scan after restart (partial indexes keep it proportional to the backlog). |
| Disconnect | Hide, keep data | Reconnects are instant and need no model calls. Disconnected data stays at rest; a retention window could purge it after N days. |
| Layout | Postgres; api and worker processes | Postgres gives durable commits, row and advisory locks, `LISTEN/NOTIFY` and partial indexes, which is everything this design needs. |

## Engineering notes: what measuring changed

The first version passed all 8 public scenarios on its first run. Everything below came from then measuring it against harder workloads instead of stopping there. Each one is a real failure or bottleneck, its cause, and the fix.

| # | Symptom | Cause | Fix | After |
|---|---|---|---|---|
| 1 | Backfill extraction stuck near 110/s, theory says 160 | The sidecar's real ceiling: its own overhead makes mean latency 166 ms, not 125 ([`tools/sidecar_bench.py`](tools/sidecar_bench.py) measures about 120 calls/s at concurrency 20) | None needed; it set the target | Worker runs at 117/s, 97.5% of the ceiling, with zero 429s |
| 2 | During a one-user backfill, throughput dropped to 30/s and live p95 hit 7.6 s | Every extraction committed in its own transaction under that user's lock, about 8 round trips each, so one user's work serialized | Group commit: one set-based transaction per user per batch | Commits about 3 ms; live p95 back under 1 s |
| 3 | Live p95 about 1 s | A task held its model slot during its database work too | Gate only the HTTP call; dispatch a few more tasks than slots | Live p95 0.55 s |
| 4 | 20,000-item backfill failed the 5 s live-event check (6.25 s) | Recall loaded every lineage edge (56,000 for that user, 139 ms per request), and the harness's pollers saturated the API's single event loop | Visibility as a per-memory probe that stops at the first live backer; lineage only for returned memories; 4 API processes | 28 ms per request; live p95 0.56 s |
| 5 | After wiping the database: stalls of 20 s or more, live p95 30 to 84 s, Postgres at 17 cores | My first guess (cached generic plans) was wrong; forcing custom plans did not fix it. `auto_explain` showed the real plan: every harness run creates brand-new user IDs, and with under about 100 users in a table all of them sit in Postgres's most-common-values list, so a never-seen user is estimated at **1 row**. At 1 row, scanning an index on just the `user_id` prefix and filtering afterwards costs the same as using the full key, and a join planned that way visits atomics x edges x items: 1.4 billion rows for one recall | A query-shape rule, enforced everywhere: no statement joins two user-sized tables. Every access is a full-key lookup, a `LATERAL (... LIMIT 1)` probe (which Postgres cannot flatten into a join), or an `ARRAY(...)` lookup. Statement timeouts and `auto_explain` stay on as guards | 8/8 from a wiped database; live p95 0.53 to 0.56 s; zero statements over 1 s logged |
| 6 | In the 500-user load test, a third of model calls were `consolidate` | Every topic of every backfilling user was rebuilt every 2 s, only to be replaced | Defer summaries while their user has a backlog (max 10 s) | Consolidate calls fell about 40% in the public scenarios |
| 7 | 16% of a backfill was byte-identical content | Templates, forwards, repeated invites | Reuse facts from another of the user's items with the same applied content | 20,000-item backfill: 16,731 calls instead of 20,040 |

## Measurements

All on one Windows laptop with Docker Desktop (24 cores, 15 GB for the Docker VM). Raw logs are in [`results/`](results/).

**Performance floor** ([`tools/loadtest.py`](tools/loadtest.py), [`results/loadtest.log`](results/loadtest.log)). 200,000 items for 500 users, generated with the kit's own workload generator, sent by 32 concurrent clients, from a wiped database. Four more clients issue recall queries (k = 10, a real fact as the query) the whole time.

| Phase | Result |
|---|---|
| Ingest | 200,000 events in 119 s: **1,681 events/s**, p50 18.7 ms, p95 22.0 ms, p99 25.7 ms |
| Recall during ingest | 30,427 requests: p50 3.6 ms, **p95 4.5 ms**, p99 5.1 ms |
| Recall while the 200,000-item backlog drains | 218,829 requests: p50 4.5 ms, **p95 6.0 ms**, p99 6.9 ms |
| Recall once fully derived | 7,907 requests: p50 5.0 ms, **p95 6.4 ms**, p99 7.3 ms |
| Fully derived | 1,770 s after the first event; extraction ran at the sidecar's ceiling the whole time |
| Final state | 24,000 atomic memories, 4,000 summaries, 559,057 lineage edges, 256 MB |

**The model ceiling** ([`tools/sidecar_bench.py`](tools/sidecar_bench.py)): 20 clients calling `extract()` back to back, nothing else, inside the Docker network, get about 120 successful calls/s at a mean latency of 166 ms. The worker sustains 115 to 118 calls/s under load. Raw ingest with no derivation running ([`tools/ingest_bench.py`](tools/ingest_bench.py)) is about 1,770 events/s, and about 1,650 with the worker busy.

**Harness and hard mode** ([`results/`](results/)): every scenario is checked against the kit's reference model. Highlights from the final runs:

| Scenario | Events sent | Model calls | Result |
|---|---|---|---|
| dupes, 10x (each event sent 1 to 5 times) | 9,146 | 2,971 extracts | converged |
| reorder, 10x (out-of-order versions, upstream deletes) | 8,885 | 2,063 extracts (superseded versions skipped) | converged |
| backfill, 20,000 items + 40 live events | 20,040 | 16,717 extracts | live p95 0.56 s; converged 123 s after sending (deadline 210 s) |
| crash during a 2,500-item backfill, 8 SIGKILLs | 2,900 | 2,281 extracts | converged 0.1 s after the last restart |
| edit and delete of the same items at once | 956 | 357 extracts | converged |
| disconnect mid-backfill, edits and deletes while disconnected, reconnect + replay | 3,260 | 1,424 extracts | converged 1.1 s after reconnect |

## What changes at 100x the data

- **Shard the worker by user.** Everything is already per user (lanes, locks, commits), so N workers can each take `hash(user) % N`, with an advisory lock per shard. The rate limit becomes a shared budget, for example a token bucket in Postgres or Redis.
- **Recall:** today recall reads a user's memories and scores them in Python, which is fine at hundreds per user. At 100x, store embeddings in pgvector with an index per user partition, and keep a materialized `visible` flag per memory, maintained by the worker, so reads stop probing lineage edges at all. Clean-read semantics would then need the forget transaction to clear those flags synchronously, which it can do with the same index lookups it uses today.
- **Partition** `items` and `item_facts` by user hash, and move `NOTIFY` (one global queue in Postgres) to a per-shard queue or logical replication once ingest is in the tens of thousands per second.
- **Tombstones** would move to a compact per-user structure (a sorted key set or Bloom filter in front of the table) if they ever dominated storage.

## Known limitations

- A summary can be up to about 2 s behind its facts during a burst, 10 s during that user's backfill (by design, see debouncing).
- Disconnected sources keep their data at rest until reconnected; there is no retention-based purge yet.
- One worker process. It is the throughput limit only if the model is not, which at a 20-call budget it always is.
- Recall scores all of a user's visible memories in Python on every request. Fine at the brief's scale (measured above); the 100x plan replaces it.
- Under `newer_version_restores`, an edit racing a delete of the same item has two valid outcomes, and the harness's reference model can record either. That is a property of the policy, and one more reason I chose `permanent`.

## Repo map

| Path | What |
|---|---|
| `service/api.py` | HTTP API and validation |
| `service/writes.py` | Ingest, forget, connect and disconnect transactions |
| `service/reads.py` | Visibility, recall, lineage |
| `service/worker.py` | Work discovery, dispatch, retries |
| `service/scheduler.py` | Fair lanes, delay queue, debouncer (pure, unit tested) |
| `service/derive.py` | Item extraction, group commit, summary rebuilds |
| `service/lineage.py` | Set-based lineage edits shared by api and worker |
| `service/model.py` | Sidecar client, FIFO gate, AIMD limit |
| `service/schema.sql` | The whole schema |
| `tests/` | Unit tests for the scheduling structures |
| `tools/hardmode.py` | Harder scenarios, checked against the kit's reference model |
| `tools/loadtest.py` | The 200,000-item performance floor |
| `tools/demo.py` | The live demo used in the video |
| `tools/ingest_bench.py`, `tools/sidecar_bench.py` | Micro-benchmarks behind the numbers above |
| `stats/statistics.py`, `STATISTICS.md` | Part 2 |
| `starter-kit/` | The kit, unchanged |

## Running everything

```bash
docker compose up -d --build                       # api on :8080, sidecar on :7070
python starter-kit/harness run --scenario all      # public harness (Python 3.10+, no dependencies)
python -m unittest discover tests                  # unit tests

pip install aiohttp asyncpg numpy                  # for the tools below
python tools/hardmode.py                           # harder scenarios
python tools/loadtest.py --wait-drain              # performance floor, about 30 minutes end to end
python tools/demo.py all                           # the video demo
python stats/statistics.py                         # Part 2
```

To run the suites under the other policy without editing `takehome.json`:

```bash
export REDELETE_POLICY=newer_version_restores      # the api reads it; exported so the crash scenario's restarts keep it
docker compose up -d
echo '{"redelete_policy": "newer_version_restores"}' > /tmp/restores.json
python starter-kit/harness run --scenario all --config /tmp/restores.json
python tools/hardmode.py --config /tmp/restores.json
```

CI ([`.github/workflows/ci.yml`](.github/workflows/ci.yml)) runs the unit tests, the full public harness and the faster hard-mode scenarios on every push.
