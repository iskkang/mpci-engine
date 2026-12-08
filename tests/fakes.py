"""In-memory twin of portwatch.store.SupabaseStore plus a fake clock."""

from __future__ import annotations

import copy
from datetime import date, datetime, timedelta, timezone

from portwatch.client import Clock


class FakeClock(Clock):
    def __init__(self):
        self.t = 1000.0
        self.sleeps: list[float] = []

    def monotonic(self) -> float:
        return self.t

    def sleep(self, seconds: float) -> None:
        if seconds > 0:
            self.sleeps.append(seconds)
            self.t += seconds

    def now(self) -> datetime:
        return datetime(2026, 12, 9, tzinfo=timezone.utc)


class DBFailure(RuntimeError):
    pass


class FakeStore:
    def __init__(self, snapshot_codes=()):
        self.snapshots = {c: {"port_code": c, "port_name": c, "econdb_current_index": 40.0, "ais_wait_index": None,
                              "final_mpci": None, "portwatch_historic_index": None} for c in snapshot_codes}
        self.port_map: dict[str, dict] = {}
        self.port_status: dict[str, dict] = {}
        self.daily: dict[tuple[str, str], dict] = {}
        self.missing: dict[tuple[str, str], dict] = {}
        self.runs: list[dict] = []
        self.locks: dict[str, dict] = {}
        self.mjpi_daily: dict[tuple[str, str], dict] = {}
        self.publication: dict[str, dict] = {}
        self.validation: dict[tuple[str, str], dict] = {}
        self.throughput: list[dict] = []
        self.now = datetime(2026, 12, 9, tzinfo=timezone.utc)
        # fault injection
        self.fail_daily_upsert_for: set[str] = set()
        self.fail_daily_upsert_after_rows: int | None = None
        self.fail_snapshot_update_for: set[str] = set()
        self.daily_upserts = 0

    # locks / runs
    def try_lock(self, name, holder, ttl):
        cur = self.locks.get(name)
        if cur and cur["holder"] != holder and cur["expires"] > self.now:
            return False
        self.locks[name] = {"holder": holder, "expires": self.now + timedelta(seconds=ttl)}
        return True

    def release_lock(self, name, holder):
        if self.locks.get(name, {}).get("holder") == holder:
            del self.locks[name]

    def start_run(self, job, run_key):
        self.runs.append({"id": len(self.runs) + 1, "job": job, "run_key": run_key, "status": "running"})
        return len(self.runs)

    def finish_run(self, run_id, status, summary):
        self.runs[run_id - 1].update(status=status, summary=copy.deepcopy(summary))

    # targets / map / status
    def snapshot_ports(self):
        return [copy.deepcopy(v) for _, v in sorted(self.snapshots.items())]

    def load_port_map(self):
        return copy.deepcopy(self.port_map)

    def upsert_port_map(self, rows):
        for r in rows:
            self.port_map[r["port_code"]] = {**self.port_map.get(r["port_code"], {}), **r}

    def deactivate_port_map(self, code):
        if code in self.port_map:
            self.port_map[code]["is_active"] = False

    def load_port_status(self):
        return copy.deepcopy(self.port_status)

    def upsert_port_status(self, rows):
        for r in rows:
            self.port_status[r["port_code"]] = {**self.port_status.get(r["port_code"], {}), **r}

    # daily
    def load_daily(self, codes, since, columns):
        cols = ["port_code"] + columns.split(",")
        out = {c: [] for c in codes}
        for (code, iso), row in sorted(self.daily.items()):
            if code in out and iso >= since.isoformat():
                out[code].append({k: row.get(k) for k in cols})
        return out

    def upsert_daily(self, rows):
        written = 0
        for r in rows:
            if r["port_code"] in self.fail_daily_upsert_for:
                raise DBFailure(f"injected write failure for {r['port_code']}")
            if self.fail_daily_upsert_after_rows is not None and self.daily_upserts >= self.fail_daily_upsert_after_rows:
                raise DBFailure("injected write failure mid-batch")
            key = (r["port_code"], r["recorded_date"])
            self.daily[key] = {**self.daily.get(key, {}), **copy.deepcopy(r)}
            self.daily_upserts += 1
            written += 1
        return written

    def load_missing(self, code):
        return {date.fromisoformat(d): date.fromisoformat(r["last_checked"])
                for (c, d), r in self.missing.items() if c == code}

    def upsert_missing(self, rows):
        for r in rows:
            self.missing[(r["port_code"], r["recorded_date"])] = dict(r)

    def delete_missing(self, code, dates):
        for d in dates:
            self.missing.pop((code, d.isoformat()), None)

    # MPCI
    def update_snapshot(self, code, data):
        if code in self.fail_snapshot_update_for:
            raise DBFailure(f"injected snapshot failure for {code}")
        if code in self.snapshots:
            self.snapshots[code].update(copy.deepcopy(data))

    # MJPI
    def upsert_mjpi_daily(self, rows):
        for r in rows:
            self.mjpi_daily[(r["scope"], r["obs_date"])] = dict(r)
        return len(rows)

    def delete_mjpi_other_versions(self, scope, version):
        for k in [k for k, v in self.mjpi_daily.items() if k[0] == scope and v.get("calc_version") != version]:
            del self.mjpi_daily[k]

    def load_publication(self, scope):
        return copy.deepcopy(self.publication.get(scope))

    def upsert_publication(self, row):
        self.publication[row["scope"]] = {**self.publication.get(row["scope"], {}), **copy.deepcopy(row)}

    def load_throughput(self, codes):
        return [r for r in self.throughput if r["port_code"] in codes]

    def upsert_validation(self, row):
        self.validation[(row["scope"], row["validation_date"])] = dict(row)
