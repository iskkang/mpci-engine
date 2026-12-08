"""Integration fixtures: a disposable Postgres + PostgREST (never production).

Required environment (set by .github/workflows/regression.yml):
  MPCI_INTEGRATION=1
  MPCI_TEST_PG_DSN        postgresql://postgres:postgres@localhost:5432/mpci_test
  MPCI_TEST_POSTGREST_URL http://127.0.0.1:3000
  MPCI_TEST_JWT_SECRET    secret PostgREST was started with
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import os
import sys
import time
from urllib.parse import urlparse

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import pytest

LOCAL_HOSTS = {"localhost", "127.0.0.1", "::1"}
TABLES = ["portwatch_port_daily", "portwatch_port_map", "portwatch_port_status", "portwatch_missing_dates",
          "mpci_pipeline_runs", "mpci_job_locks", "mjpi_daily", "mjpi_publication", "mjpi_validation",
          "port_snapshots", "port_throughput"]


def pytest_collection_modifyitems(config, items):
    if os.getenv("MPCI_INTEGRATION") == "1":
        return
    skip = pytest.mark.skip(reason="integration tests need MPCI_INTEGRATION=1 and a disposable Postgres/PostgREST")
    for item in items:
        if "integration" in str(item.fspath):
            item.add_marker(skip)


def _require_local(url: str, what: str) -> None:
    host = urlparse(url).hostname
    if host not in LOCAL_HOSTS:
        raise RuntimeError(f"refusing to run integration tests against non-local {what}: {host}")


def make_jwt(secret: str, role: str = "service_role") -> str:
    def b64(obj) -> str:
        raw = json.dumps(obj, separators=(",", ":")).encode()
        return base64.urlsafe_b64encode(raw).rstrip(b"=").decode()
    head = b64({"alg": "HS256", "typ": "JWT"})
    body = b64({"role": role, "iss": "mpci-test", "exp": int(time.time()) + 3600})
    sig = hmac.new(secret.encode(), f"{head}.{body}".encode(), hashlib.sha256).digest()
    return f"{head}.{body}.{base64.urlsafe_b64encode(sig).rstrip(b'=').decode()}"


@pytest.fixture(scope="session")
def pg_dsn():
    dsn = os.environ["MPCI_TEST_PG_DSN"]
    _require_local(dsn, "database")
    return dsn


@pytest.fixture(scope="session")
def rest_url():
    from rest_proxy import start

    target = os.environ["MPCI_TEST_POSTGREST_URL"]
    _require_local(target, "PostgREST")
    server, url = start(target)
    yield url
    server.shutdown()


@pytest.fixture
def sql(pg_dsn):
    import psycopg

    conn = psycopg.connect(pg_dsn, autocommit=True)
    with conn.cursor() as cur:
        cur.execute("DROP TRIGGER IF EXISTS test_fail_write ON portwatch_port_daily")
        cur.execute("TRUNCATE " + ", ".join(TABLES) + " RESTART IDENTITY")

    def run(query, params=None):
        with conn.cursor() as cur:
            cur.execute(query, params)
            return cur.fetchall() if cur.description else None

    yield run
    with conn.cursor() as cur:
        cur.execute("DROP TRIGGER IF EXISTS test_fail_write ON portwatch_port_daily")
    conn.close()


@pytest.fixture
def store(rest_url, sql, monkeypatch):
    from supabase import create_client

    from portwatch.store import SupabaseStore

    key = make_jwt(os.environ["MPCI_TEST_JWT_SECRET"])
    monkeypatch.setenv("SUPABASE_URL", rest_url)
    monkeypatch.setenv("SUPABASE_SERVICE_KEY", key)
    return SupabaseStore(create_client(rest_url, key))
