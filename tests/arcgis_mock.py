"""Deterministic stand-in for the PortWatch ArcGIS REST endpoints.

Used two ways:
  * unit tests: ``mock.transport()`` -> httpx.MockTransport (no sockets)
  * integration tests: ``mock.serve()`` -> real HTTP server on 127.0.0.1

Faults are queued per request type and consumed in order, so a test can say
"first two daily requests for port862 get JSON 429, then succeed".
"""

from __future__ import annotations

import json
import math
import re
import threading
from collections import deque
from datetime import date, datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

import httpx

EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
WHERE_RE = re.compile(r"portid='([^']+)' AND date >= '(\d{4}-\d{2}-\d{2})' AND date <= '(\d{4}-\d{2}-\d{2})'")

CATALOG = [  # mirrors the real catalog's quirks (space in LOCODE, legacy codes, shared LOCODEs)
    {"portid": "port1305", "portname": "Tokyo", "LOCODE": "JP TYO", "ISO3": "JPN", "country": "Japan"},
    {"portid": "port1417", "portname": "Yokohama", "LOCODE": "JP YOK", "ISO3": "JPN", "country": "Japan"},
    {"portid": "port555", "portname": "Kawasaki", "LOCODE": "JP KWS", "ISO3": "JPN", "country": "Japan"},
    {"portid": "port786", "portname": "Nagoya", "LOCODE": "JP NGO", "ISO3": "JPN", "country": "Japan"},
    {"portid": "port862", "portname": "Osaka", "LOCODE": "JP OSA;JP SAK", "ISO3": "JPN", "country": "Japan"},
    {"portid": "port581", "portname": "Kobe", "LOCODE": "JP UKB", "ISO3": "JPN", "country": "Japan"},
    {"portid": "port439", "portname": "Hakata", "LOCODE": "JP HTD", "ISO3": "JPN", "country": "Japan"},
    {"portid": "port1065", "portname": "Busan", "LOCODE": "KR PUS", "ISO3": "KOR", "country": "Korea"},
    {"portid": "port1114", "portname": "Rotterdam", "LOCODE": "NL RTM", "ISO3": "NLD", "country": "Netherlands"},
    {"portid": "port664", "portname": "Los Angeles-Long Beach", "LOCODE": "US LAX", "ISO3": "USA", "country": "US"},
    {"portid": "port815", "portname": "New York-New Jersey", "LOCODE": None, "ISO3": "USA", "country": "US"},
    {"portid": "port1188", "portname": "Shanghai", "LOCODE": "CN SGH", "ISO3": "CHN", "country": "China"},
    {"portid": "port2027", "portname": "Shanghai (Yangshan)", "LOCODE": None, "ISO3": "CHN", "country": "China"},
    {"portid": "port824", "portname": "Ningbo", "LOCODE": "CN NBO", "ISO3": "CHN", "country": "China"},
    {"portid": "port1069", "portname": "Qingdao Port", "LOCODE": "CN QDG", "ISO3": "CHN", "country": "China"},
    {"portid": "port776", "portname": "Mumbai-Jawaharlal Nehru (Nhava Sheva)", "LOCODE": "IN BOM", "ISO3": "IND",
     "country": "India"},
    {"portid": "port1182", "portname": "Serangoon Harbor", "LOCODE": "SG SIN", "ISO3": "SGP", "country": "Singapore"},
    {"portid": "port1201", "portname": "Singapore", "LOCODE": "SG SIN", "ISO3": "SGP", "country": "Singapore"},
    {"portid": "port892", "portname": "Pelabuhan Sungai Udang", "LOCODE": "MY PKG", "ISO3": "MYS", "country": "Malaysia"},
    {"portid": "port960", "portname": "Port Klang", "LOCODE": "MY PKG", "ISO3": "MYS", "country": "Malaysia"},
    {"portid": "port900", "portname": "Dup A", "LOCODE": "XX DUP", "ISO3": "XXX", "country": "Test"},
    {"portid": "port901", "portname": "Dup B", "LOCODE": "XX DUP", "ISO3": "XXX", "country": "Test"},
]


def to_epoch_ms(d: date) -> int:
    return int((datetime(d.year, d.month, d.day, tzinfo=timezone.utc) - EPOCH).total_seconds() * 1000)


def synthetic(portid: str, d: date) -> dict:
    """Seasonal, slowly growing, integer calls / fractional tonnage."""
    seed = sum(ord(c) for c in portid)
    doy = d.timetuple().tm_yday
    season = 1 + 0.15 * math.sin(2 * math.pi * doy / 365.25)
    growth = 1 + 0.02 * (d.year - 2019)
    weekly = 1 + 0.05 * ((d.weekday() + seed) % 7 - 3) / 3
    calls = int(round((10 + seed % 17) * season * weekly))
    vol = (20000 + (seed % 50) * 400) * season * growth * weekly
    return {
        "portcalls": calls * 3, "portcalls_container": calls, "portcalls_dry_bulk": calls // 2,
        "portcalls_general_cargo": calls // 3, "portcalls_roro": calls // 5, "portcalls_tanker": calls // 4,
        "portcalls_cargo": calls * 2,
        "import": round(vol * 2.1, 3), "export": round(vol * 1.9, 3),
        "import_container": round(vol * 0.55, 3), "export_container": round(vol * 0.45, 3),
    }


class ArcGISMock:
    def __init__(self, data_end: date, data_start: date = date(2019, 1, 1), date_format: str = "epoch"):
        self.data_start = data_start
        self.data_end = data_end
        self.date_format = date_format              # epoch | iso | iso_ts
        self.port_date_format: dict[str, str] = {}
        self.catalog = [dict(r) for r in CATALOG]
        self.overrides: dict[tuple[str, date], object] = {}   # value dict | None (drop) | list (duplicates)
        self.port_start: dict[str, date] = {}
        self.faults: dict[str, deque] = {}           # key: "catalog" | "daily" | "daily:<portid>"
        self.persistent_faults: dict[str, dict] = {}
        self.requests: list[dict] = []
        self.lock = threading.Lock()

    # ── configuration helpers ────────────────────────────────────────
    def add_faults(self, key: str, *faults: dict) -> None:
        self.faults.setdefault(key, deque()).extend(faults)

    def count(self, kind: str | None = None, portid: str | None = None) -> int:
        return sum(1 for r in self.requests if (kind is None or r["kind"] == kind)
                   and (portid is None or r.get("portid") == portid))

    # ── request handling ─────────────────────────────────────────────
    def handle(self, path: str, params: dict) -> tuple[int, dict, bytes]:
        kind = "catalog" if "PortWatch_ports_database" in path else "daily"
        m = WHERE_RE.search(params.get("where", "")) if kind == "daily" else None
        portid = m.group(1) if m else None
        with self.lock:
            self.requests.append({"kind": kind, "portid": portid, "params": dict(params)})
            fault = None
            for key in (f"{kind}:{portid}" if portid else None, kind):
                if key and key in self.persistent_faults:
                    fault = self.persistent_faults[key]
                    break
                if key and self.faults.get(key):
                    fault = self.faults[key].popleft()
                    break
        if fault:
            return self._fault(fault)
        if kind == "catalog":
            feats = [{"attributes": r} for r in sorted(self.catalog, key=lambda r: r["portid"])]
        else:
            if not m:
                return 200, {}, json.dumps({"error": {"code": 400, "message": "bad where"}}).encode()
            feats = self._daily(portid, date.fromisoformat(m.group(2)), date.fromisoformat(m.group(3)))
        offset = int(params.get("resultOffset", 0))
        size = int(params.get("resultRecordCount", 1000))
        page = feats[offset:offset + size]
        body = {"features": page, "exceededTransferLimit": offset + size < len(feats)}
        return 200, {"Content-Type": "application/json"}, json.dumps(body).encode()

    def _daily(self, portid: str, start: date, end: date) -> list[dict]:
        out = []
        first = max(start, self.port_start.get(portid, self.data_start))
        d = first
        while d <= min(end, self.data_end):
            ov = self.overrides.get((portid, d), "absent")
            if ov is None:
                d += timedelta(days=1)
                continue
            values = [synthetic(portid, d)] if ov == "absent" else (ov if isinstance(ov, list) else [ov])
            for v in values:
                attrs = {**synthetic(portid, d), **v} if isinstance(v, dict) else v
                attrs = {"date": self._fmt(portid, d), "portid": portid, **attrs}
                out.append({"attributes": attrs})
            d += timedelta(days=1)
        return out

    def _fmt(self, portid: str, d: date):
        fmt = self.port_date_format.get(portid, self.date_format)
        if fmt == "iso":
            return d.isoformat()
        if fmt == "iso_ts":
            return f"{d.isoformat()}T00:00:00Z"
        return to_epoch_ms(d)

    @staticmethod
    def _fault(f: dict) -> tuple[int, dict, bytes]:
        t = f["type"]
        if t == "http429":
            headers = {"Retry-After": f["retry_after"]} if "retry_after" in f else {}
            return 429, headers, b'{"error":{"code":429,"message":"Too many requests"}}'
        if t == "json429":
            return 200, {"Content-Type": "application/json"}, json.dumps({"error": {
                "code": 429, "message": "Unable to perform query. Too many requests.",
                "details": [f.get("detail", "API calls quota exceeded (25250 request units)! maximum allowed "
                                             "request units (6000) per Minute. Retry after 60 sec.")]}}).encode()
        if t == "http5xx":
            return f.get("status", 503), {}, b"<html>Service Unavailable</html>"
        if t == "json500":
            return 200, {}, b'{"error":{"code":500,"message":"Internal error"}}'
        if t == "html200":
            return 200, {"Content-Type": "text/html"}, b"<html>gateway</html>"
        if t == "json400":
            return 200, {}, b'{"error":{"code":400,"message":"Invalid query","details":["bad field"]}}'
        if t in ("timeout", "connect"):
            return -1, {"_raise": t}, b""
        raise ValueError(t)

    # ── adapters ─────────────────────────────────────────────────────
    def transport(self) -> httpx.MockTransport:
        def handler(request: httpx.Request) -> httpx.Response:
            params = {k: v for k, v in request.url.params.items()}
            status, headers, body = self.handle(request.url.path, params)
            if status == -1:
                if headers["_raise"] == "timeout":
                    raise httpx.ReadTimeout("mock timeout", request=request)
                raise httpx.ConnectError("mock connection refused", request=request)
            return httpx.Response(status, headers=headers, content=body, request=request)
        return httpx.MockTransport(handler)

    def serve(self) -> tuple[ThreadingHTTPServer, str]:
        mock = self

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):  # noqa: N802
                url = urlparse(self.path)
                params = {k: v[0] for k, v in parse_qs(url.query).items()}
                status, headers, body = mock.handle(url.path, params)
                if status == -1:  # simulate a dropped connection
                    self.close_connection = True
                    return
                self.send_response(status)
                for k, v in headers.items():
                    self.send_header(k, v)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, *args):
                pass

        server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        return server, f"http://127.0.0.1:{server.server_address[1]}"

    def urls(self, base: str) -> dict:
        return {
            "PORTWATCH_CATALOG_URL": f"{base}/arcgis/rest/services/PortWatch_ports_database/FeatureServer/0/query",
            "PORTWATCH_DAILY_URL": f"{base}/ArcGIS/rest/services/Daily_Ports_Data/FeatureServer/0/query",
        }
