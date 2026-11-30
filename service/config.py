"""Settings, all from the environment, with defaults that work under docker compose."""

from __future__ import annotations

import json
import os
from pathlib import Path


def _policy() -> str:
    explicit = os.environ.get("REDELETE_POLICY")
    if explicit:
        return explicit
    path = Path(os.environ.get("TAKEHOME_CONFIG", Path(__file__).resolve().parent.parent / "takehome.json"))
    try:
        return json.loads(path.read_text()).get("redelete_policy", "permanent")
    except FileNotFoundError:
        return "permanent"


DATABASE_URL = os.environ.get("DATABASE_URL", "postgres://postgres:takehome@localhost:5432/postgres")
MEMKIT_URL = os.environ.get("MEMKIT_URL", "http://localhost:7070").rstrip("/")
PORT = int(os.environ.get("PORT", "8080"))
API_PROCESSES = int(os.environ.get("API_PROCESSES", "4"))

REDELETE_POLICY = _policy()
if REDELETE_POLICY not in ("permanent", "newer_version_restores"):
    raise SystemExit(f"unknown redelete_policy {REDELETE_POLICY!r}")

# Model calls. The sidecar allows 20 in flight across extract() and consolidate().
MODEL_CONCURRENCY = int(os.environ.get("MODEL_CONCURRENCY", "20"))
MODEL_TIMEOUT_S = float(os.environ.get("MODEL_TIMEOUT_S", "5"))
TASK_OVERCOMMIT = int(os.environ.get("TASK_OVERCOMMIT", "8"))

# Summary debouncing: rebuild once a topic has been quiet this long, but never wait longer than the cap.
SUMMARY_QUIET_S = float(os.environ.get("SUMMARY_QUIET_S", "0.3"))
SUMMARY_MAX_WAIT_S = float(os.environ.get("SUMMARY_MAX_WAIT_S", "2.0"))
# While a user still has items queued, their summaries wait for the backlog to drain, up to this long.
SUMMARY_BACKLOG_MAX_S = float(os.environ.get("SUMMARY_BACKLOG_MAX_S", "10.0"))

# Scheduler: while sparse (new or short) lanes wait, bulk lanes still get one dispatch in this many.
BULK_SHARE_EVERY = int(os.environ.get("BULK_SHARE_EVERY", "4"))

# Safety net behind LISTEN/NOTIFY: rescan the database for unfinished work this often.
SWEEP_INTERVAL_S = float(os.environ.get("SWEEP_INTERVAL_S", "15"))
