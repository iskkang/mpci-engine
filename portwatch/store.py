"""Supabase (PostgREST) persistence for the PortWatch pipeline.

Only this module knows table names. Tests use an in-memory twin
(tests/fakes.py) with the same method set; integration tests run this class
against a disposable Postgres + PostgREST.
"""

from __future__ import annotations

import logging
import os
from datetime import date, datetime, timezone

log = logging.getLogger("portwatch.store")

PAGE = 1000
CHUNK = 500


def create_supabase_client():
    from supabase import create_client  # imported lazily: unit tests do not need it

    return create_client(os.environ["SUPABASE_URL"], os.environ["SUPABASE_SERVICE_KEY"])


class SupabaseStore:
    def __init__(self, client):
        self.sb = client

    # ── helpers ────────────────────────────────────────────────────────
    def _all(self, build) -> list[dict]:
        rows: list[dict] = []
        offset = 0
        while True:
            part = build().range(offset, offset + PAGE - 1).execute().data or []
            rows.extend(part)
            if len(part) < PAGE:
                return rows
            offset += PAGE

    def _upsert(self, table: str, rows: list[dict], on_conflict: str) -> int:
        written = 0
        for start in range(0, len(rows), CHUNK):
            chunk = rows[start:start + CHUNK]
            self.sb.table(table).upsert(chunk, on_conflict=on_conflict).execute()
            written += len(chunk)
        return written

    # ── locking / run log ──────────────────────────────────────────────
    def try_lock(self, name: str, holder: str, ttl_seconds: int) -> bool:
        res = self.sb.rpc("mpci_try_lock", {"p_name": name, "p_holder": holder, "p_ttl_seconds": ttl_seconds}).execute()
        return bool(res.data)

    def release_lock(self, name: str, holder: str) -> None:
        self.sb.rpc("mpci_release_lock", {"p_name": name, "p_holder": holder}).execute()

    def start_run(self, job: str, run_key: str) -> int | None:
        res = self.sb.table("mpci_pipeline_runs").insert({"job": job, "run_key": run_key, "status": "running"}).execute()
        return (res.data or [{}])[0].get("id")

    def finish_run(self, run_id: int | None, status: str, summary: dict) -> None:
        if run_id is None:
            return
        self.sb.table("mpci_pipeline_runs").update(
            {"status": status, "summary": summary, "finished_at": datetime.now(timezone.utc).isoformat()}
        ).eq("id", run_id).execute()

    # ── targets / mapping / status ─────────────────────────────────────
    def snapshot_ports(self) -> list[dict]:
        return self._all(lambda: self.sb.table("port_snapshots").select(
            "port_code,port_name,country,lat,lon,econdb_current_index,ais_wait_index,"
            "final_mpci,portwatch_historic_index").order("port_code"))

    def load_port_map(self) -> dict[str, dict]:
        rows = self._all(lambda: self.sb.table("portwatch_port_map").select("*").order("port_code"))
        return {r["port_code"]: r for r in rows}

    def upsert_port_map(self, rows: list[dict]) -> None:
        self._upsert("portwatch_port_map", rows, "port_code")

    def deactivate_port_map(self, code: str) -> None:
        self.sb.table("portwatch_port_map").update({"is_active": False}).eq("port_code", code).execute()

    def load_port_status(self) -> dict[str, dict]:
        rows = self._all(lambda: self.sb.table("portwatch_port_status").select("*").order("port_code"))
        return {r["port_code"]: r for r in rows}

    def upsert_port_status(self, rows: list[dict]) -> None:
        self._upsert("portwatch_port_status", rows, "port_code")

    # ── daily observations ─────────────────────────────────────────────
    def load_daily(self, codes: list[str], since: date, columns: str) -> dict[str, list[dict]]:
        out: dict[str, list[dict]] = {c: [] for c in codes}
        if not codes:
            return out
        rows = self._all(lambda: self.sb.table("portwatch_port_daily").select("port_code," + columns)
                         .in_("port_code", codes).gte("recorded_date", since.isoformat())
                         .order("port_code").order("recorded_date"))
        for r in rows:
            out.setdefault(r["port_code"], []).append(r)
        return out

    def upsert_daily(self, rows: list[dict]) -> int:
        return self._upsert("portwatch_port_daily", rows, "port_code,recorded_date")

    def load_missing(self, code: str) -> dict[date, date]:
        rows = self._all(lambda: self.sb.table("portwatch_missing_dates").select("recorded_date,last_checked")
                         .eq("port_code", code).order("recorded_date"))
        return {date.fromisoformat(r["recorded_date"][:10]): date.fromisoformat(r["last_checked"][:10]) for r in rows}

    def upsert_missing(self, rows: list[dict]) -> None:
        self._upsert("portwatch_missing_dates", rows, "port_code,recorded_date")

    def delete_missing(self, code: str, dates: list[date]) -> None:
        iso = [d.isoformat() for d in dates]
        for start in range(0, len(iso), 200):
            self.sb.table("portwatch_missing_dates").delete().eq("port_code", code) \
                .in_("recorded_date", iso[start:start + 200]).execute()

    # ── MPCI ───────────────────────────────────────────────────────────
    def update_snapshot(self, code: str, data: dict) -> None:
        self.sb.table("port_snapshots").update(data).eq("port_code", code).execute()

    # ── MJPI ───────────────────────────────────────────────────────────
    def upsert_mjpi_daily(self, rows: list[dict]) -> int:
        return self._upsert("mjpi_daily", rows, "scope,obs_date")

    def delete_mjpi_other_versions(self, scope: str, calc_version: str) -> None:
        self.sb.table("mjpi_daily").delete().eq("scope", scope) \
            .or_(f"calc_version.is.null,calc_version.neq.{calc_version}").execute()

    def load_publication(self, scope: str) -> dict | None:
        rows = self.sb.table("mjpi_publication").select("*").eq("scope", scope).limit(1).execute().data
        return rows[0] if rows else None

    def upsert_publication(self, row: dict) -> None:
        self.sb.table("mjpi_publication").upsert(row, on_conflict="scope").execute()

    def load_throughput(self, codes: list[str]) -> list[dict]:
        return self._all(lambda: self.sb.table("port_throughput").select("port_code,year,month,teu")
                         .in_("port_code", codes).order("port_code").order("year").order("month"))

    def upsert_validation(self, row: dict) -> None:
        self.sb.table("mjpi_validation").upsert(row, on_conflict="scope,validation_date").execute()
