"""LOCODE -> PortWatch portid resolution.

Strict by design (no fuzzy/geo matching): a port is mapped only when
  * its LOCODE appears in exactly one catalog row (LOCODE fields may hold
    several codes separated by ';' or ','), or
  * PORTWATCH_PORT_MAP names a portid that exists in the catalog and does not
    contradict a unique catalog LOCODE match.
Two targets resolving to the same portid are both rejected (their histories
would be indistinguishable).
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import datetime, timezone

VERIFIED_METHODS = ("locode", "manual")
_SPLIT = re.compile(r"[;,/|]")


def normalize_code(value) -> str:
    return "".join(str(value or "").upper().split())


def parse_locodes(raw) -> list[str]:
    return [c for c in (normalize_code(p) for p in _SPLIT.split(str(raw or ""))) if c]


def parse_manual_map(raw: str | None) -> dict[str, str]:
    result: dict[str, str] = {}
    for part in (raw or "").split(","):
        if ":" not in part:
            continue
        code, portid = part.split(":", 1)
        code, portid = normalize_code(code), portid.strip()
        if code and portid:
            result[code] = portid
    return result


@dataclass(frozen=True)
class Resolution:
    port_code: str
    status: str            # mapped | unmapped | ambiguous | conflict | rejected
    portid: str | None = None
    method: str | None = None
    name: str | None = None
    reason: str = ""
    catalog_row: dict | None = None

    def map_row(self) -> dict:
        row = self.catalog_row or {}
        return {
            "port_code": self.port_code,
            "portwatch_portid": self.portid,
            "portwatch_name": row.get("portname") or self.name,
            "portwatch_country": row.get("country"),
            "portwatch_iso3": row.get("ISO3"),
            "locode": row.get("LOCODE"),
            "match_method": self.method,
            "match_score": 1.0,
            "distance_km": None,
            "is_active": True,
            "updated_at": datetime.now(timezone.utc).isoformat(),
        }


def build_locode_index(catalog: list[dict]) -> dict[str, list[dict]]:
    index: dict[str, list[dict]] = {}
    for row in catalog:
        if not row.get("portid"):
            continue
        for code in parse_locodes(row.get("LOCODE")):
            index.setdefault(code, []).append(row)
    return index


def resolve_from_catalog(codes: list[str], catalog: list[dict], manual: dict[str, str]) -> dict[str, Resolution]:
    by_portid = {str(r["portid"]): r for r in catalog if r.get("portid")}
    index = build_locode_index(catalog)
    out: dict[str, Resolution] = {}
    for code in codes:
        rows = index.get(code, [])
        unique = rows[0] if len(rows) == 1 else None
        manual_pid = manual.get(code)
        if manual_pid:
            if manual_pid not in by_portid:
                out[code] = Resolution(code, "rejected", reason=f"manual portid {manual_pid} not in catalog")
                continue
            if unique and str(unique["portid"]) != manual_pid:
                out[code] = Resolution(code, "conflict",
                                       reason=f"manual {manual_pid} contradicts catalog LOCODE match {unique['portid']}")
                continue
            row = by_portid[manual_pid]
            out[code] = Resolution(code, "mapped", manual_pid, "manual", row.get("portname"), catalog_row=row)
            continue
        if not rows:
            out[code] = Resolution(code, "unmapped", reason="LOCODE not in PortWatch catalog")
            continue
        if len(rows) > 1:
            out[code] = Resolution(code, "ambiguous",
                                   reason="LOCODE on several catalog rows: " + ",".join(str(r["portid"]) for r in rows))
            continue
        if code == "SGSIN" and "serangoon" in str(unique.get("portname", "")).lower():
            out[code] = Resolution(code, "rejected",
                                   reason="SGSIN LOCODE points to Serangoon Harbor; set PORTWATCH_PORT_MAP after review")
            continue
        out[code] = Resolution(code, "mapped", str(unique["portid"]), "locode", unique.get("portname"), catalog_row=unique)
    return _reject_shared_portids(out)


def resolve_from_stored(codes: list[str], stored: dict[str, dict], manual: dict[str, str]) -> dict[str, Resolution]:
    """Use previously verified mappings (no API call)."""
    out: dict[str, Resolution] = {}
    for code in codes:
        row = stored.get(code)
        if not row or not row.get("is_active") or row.get("match_method") not in VERIFIED_METHODS:
            continue
        if code in manual and manual[code] != row.get("portwatch_portid"):
            continue  # manual map changed since last verification -> needs catalog check
        out[code] = Resolution(code, "mapped", str(row["portwatch_portid"]), row["match_method"],
                               row.get("portwatch_name"), catalog_row=None)
    return _reject_shared_portids(out)


def _reject_shared_portids(res: dict[str, Resolution]) -> dict[str, Resolution]:
    owners: dict[str, list[str]] = {}
    for code, r in res.items():
        if r.status == "mapped":
            owners.setdefault(r.portid, []).append(code)
    for pid, codes in owners.items():
        if len(codes) > 1:
            for code in codes:
                res[code] = Resolution(code, "ambiguous", reason=f"portid {pid} shared by {','.join(sorted(codes))}")
    return res
