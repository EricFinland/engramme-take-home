# Recorded results

Raw output from the final runs behind the numbers in the main README, on a Windows laptop running Docker Desktop (24 cores, 15 GB for the Docker VM). Every scenario is checked against the starter kit's own reference model.

| File | What ran |
|---|---|
| `harness-public.log` | `python starter-kit/harness run --scenario all`, from a freshly wiped database |
| `hardmode.log` | `python tools/hardmode.py`: all 6 harder scenarios |
| `restores-harness.log` | The public harness with `redelete_policy: newer_version_restores` |
| `restores-hardmode.log` | Hard mode under the same policy (the 20,000-item backfill is policy-independent, so it is skipped) |
| `loadtest.log` | `python tools/loadtest.py --wait-drain`: 200,000 items across 500 users, from a wiped database |
| `statistics-output.txt` | `python stats/statistics.py`: Part 2 closed form and Monte Carlo |

The harness and hard-mode logs print their seed at the top, so those runs can be replayed with `--seed`. The load test uses a fixed seed.
