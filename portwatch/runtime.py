"""Job runtime: database lease lock, run log, and report output.

Every job that writes PortWatch-derived data holds the ``portwatch-pipeline``
lease while it writes. GitHub Actions ``concurrency`` already serializes the
scheduled workflow; the lease additionally protects against manual runs,
re-runs and local executions writing at the same time.
"""

from __future__ import annotations

import json
import logging
import os
import socket
import uuid
from datetime import datetime, timezone

log = logging.getLogger("portwatch.runtime")

LOCK_NAME = "portwatch-pipeline"
EXIT_OK = 0
EXIT_FATAL = 1
EXIT_LOCKED = 75


class LockLost(RuntimeError):
    pass


class LockNotAcquired(RuntimeError):
    pass


def default_holder() -> str:
    run = os.getenv("MPCI_RUN_KEY") or os.getenv("GITHUB_RUN_ID")
    if run:
        return f"gha:{run}:{os.getenv('GITHUB_RUN_ATTEMPT', '1')}"
    return f"local:{socket.gethostname()}:{os.getpid()}:{uuid.uuid4().hex[:8]}"


class Lease:
    def __init__(self, store, ttl_seconds: int, holder: str | None = None, name: str = LOCK_NAME):
        self.store = store
        self.ttl = ttl_seconds
        self.holder = holder or default_holder()
        self.name = name
        self.held = False

    def acquire(self) -> None:
        if not self.store.try_lock(self.name, self.holder, self.ttl):
            raise LockNotAcquired(f"lock {self.name!r} is held by another run")
        self.held = True

    def renew(self) -> None:
        """Extend the lease before a write; abort if someone else owns it now."""
        if not self.held or not self.store.try_lock(self.name, self.holder, self.ttl):
            self.held = False
            raise LockLost(f"lock {self.name!r} lost; refusing to write")

    def release(self) -> None:
        if self.held:
            try:
                self.store.release_lock(self.name, self.holder)
            except Exception:  # lease expires on its own
                log.exception("lock release failed (lease will expire)")
            self.held = False


def write_report(job: str, report: dict) -> None:
    """Persist the run report for the workflow (artifact + step summary)."""
    out_dir = os.getenv("MPCI_REPORT_DIR")
    if out_dir:
        os.makedirs(out_dir, exist_ok=True)
        with open(os.path.join(out_dir, f"{job}.json"), "w", encoding="utf-8") as fh:
            json.dump(report, fh, ensure_ascii=False, indent=2, default=str)
    summary = os.getenv("GITHUB_STEP_SUMMARY")
    if summary:
        with open(summary, "a", encoding="utf-8") as fh:
            fh.write(f"\n### {job}\n\n```json\n{json.dumps(report.get('headline', report), ensure_ascii=False, indent=2, default=str)}\n```\n")


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()
