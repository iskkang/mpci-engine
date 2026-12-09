from datetime import datetime, timedelta, timezone

import httpx
import pytest

from portwatch.client import (BudgetExhausted, CircuitOpenError, PermanentError, PortWatchClient, RateLimitError,
                              TransientError, parse_retry_after, retry_hint_from_error)
from portwatch.config import Settings
from fakes import FakeClock

URL = "https://example.test/arcgis/rest/services/Daily_Ports_Data/FeatureServer/0/query"
OK = {"features": [{"attributes": {"x": 1}}]}


def make(responses, **overrides):
    """responses: list of httpx.Response | Exception | callable(request)."""
    queue = list(responses)
    seen = []

    def handler(request):
        seen.append(request)
        item = queue.pop(0) if queue else httpx.Response(200, json=OK)
        if isinstance(item, Exception):
            raise item
        if callable(item):
            return item(request)
        return item

    settings = Settings(jitter_seconds=0, **overrides)
    clock = FakeClock()
    client = PortWatchClient(settings, http=httpx.Client(transport=httpx.MockTransport(handler)), clock=clock)
    return client, clock, seen


def r429(**headers):
    return httpx.Response(429, headers=headers, content=b"")


def json429(detail="Retry after 60 sec."):
    return httpx.Response(200, json={"error": {"code": 429, "message": "Too many requests.", "details": [detail]}})


# ── 429 handling ─────────────────────────────────────────────────────────
def test_http_429_then_success_honours_retry_after():
    client, clock, seen = make([r429(**{"Retry-After": "90"}), httpx.Response(200, json=OK)])
    assert client.query(URL, {}, label="t") == OK
    assert client.stats.rate_limited_http == 1 and client.stats.retries == 1
    assert any(s >= 90 for s in clock.sleeps)
    assert len(seen) == 2


def test_json_429_in_http_200_is_rate_limit():
    client, clock, _ = make([json429("Retry after 75 sec."), httpx.Response(200, json=OK)])
    assert client.query(URL, {}) == OK
    assert client.stats.rate_limited_json == 1
    assert any(s >= 75 for s in clock.sleeps)


def test_production_error_payload_is_recognised():
    # Exact payload from failed run 47808871664
    body = {"error": {"code": 429, "message": "Unable to perform query. Too many requests.",
                      "details": ["API calls quota exceeded (25250 request units)! maximum allowed request units "
                                  "(6000) per Minute. Retry after 60 sec."]}}
    client, clock, _ = make([httpx.Response(200, json=body), httpx.Response(200, json=OK)])
    assert client.query(URL, {}) == OK
    assert retry_hint_from_error(body) == 60
    assert min(s for s in clock.sleeps if s >= 60) >= 60


def test_rate_limit_raises_pacing_for_rest_of_run():
    client, clock, _ = make([json429(), httpx.Response(200, json=OK), httpx.Response(200, json=OK)],
                            request_interval=2.0)
    client.query(URL, {})
    assert client.interval >= 10.0
    before = clock.t
    client.query(URL, {})
    assert clock.t - before >= 10.0 - 1e-6


@pytest.mark.parametrize("header", ["soon", "", "-5", "nan", "inf", "1e999", "Wed, 99 Foo 2026 xx:yy:zz GMT", b"\xe2\x88\x9e", "60s"])
def test_malformed_retry_after_falls_back_to_minimum(header):
    client, clock, _ = make([r429(**{"Retry-After": header}), httpx.Response(200, json=OK)])
    assert client.query(URL, {}) == OK
    assert client.settings.rate_limit_min_wait <= clock.sleeps[-1] <= client.settings.rate_limit_max_wait


def test_parse_retry_after_variants():
    now = datetime(2026, 12, 9, tzinfo=timezone.utc)
    assert parse_retry_after("120", now) == 120
    assert parse_retry_after("1.5", now) == 1.5
    assert parse_retry_after(None, now) is None
    assert parse_retry_after("garbage", now) is None
    assert parse_retry_after("-1", now) is None
    when = (now + timedelta(seconds=30)).strftime("%a, %d %b %Y %H:%M:%S GMT")
    assert 29 <= parse_retry_after(when, now) <= 31
    past = (now - timedelta(hours=1)).strftime("%a, %d %b %Y %H:%M:%S GMT")
    assert parse_retry_after(past, now) == 0.0


def test_retry_after_longer_than_max_wait_fails_fast_and_opens_breaker():
    client, clock, seen = make([r429(**{"Retry-After": "3600"})])
    with pytest.raises(RateLimitError):
        client.query(URL, {})
    assert len(seen) == 1 and client.circuit_open
    with pytest.raises(CircuitOpenError):
        client.query(URL, {})
    assert len(seen) == 1  # nothing sent while open


def test_rate_limit_retry_exhaustion():
    client, clock, seen = make([json429()] * 10, max_attempts_per_request=3)
    with pytest.raises(RateLimitError):
        client.query(URL, {})
    assert len(seen) == 3
    assert client.stats.retries == 2
    assert client.circuit_open  # rate-limit exhaustion opens the breaker immediately


def test_run_level_retry_budget():
    client, _, seen = make([httpx.Response(503)] * 20, retry_budget=2, max_attempts_per_request=10)
    with pytest.raises(BudgetExhausted):
        client.query(URL, {})
    assert client.stats.retries == 2 and len(seen) == 3


def test_time_budget_prevents_long_wait():
    client, _, seen = make([json429()], time_budget_seconds=30)
    with pytest.raises(BudgetExhausted):
        client.query(URL, {})
    assert len(seen) == 1


# ── transient errors ─────────────────────────────────────────────────────
@pytest.mark.parametrize("failure,counter", [
    (httpx.Response(500), "server_errors"),
    (httpx.Response(502), "server_errors"),
    (httpx.Response(503, content=b"<html>down</html>"), "server_errors"),
    (httpx.Response(504), "server_errors"),
    (httpx.Response(200, json={"error": {"code": 500, "message": "boom"}}), "server_errors"),
    (httpx.ReadTimeout("slow"), "timeouts"),
    (httpx.ConnectTimeout("slow connect"), "timeouts"),
    (httpx.ConnectError("refused"), "connection_errors"),
    (httpx.RemoteProtocolError("peer closed"), "connection_errors"),
    (httpx.Response(200, content=b"<html>gateway</html>"), "invalid_responses"),
    (httpx.Response(200, json={"no": "features"}), "invalid_responses"),
])
def test_transient_then_success(failure, counter):
    client, clock, seen = make([failure, httpx.Response(200, json=OK)])
    assert client.query(URL, {}) == OK
    assert getattr(client.stats, counter) == 1
    assert client.stats.retries == 1
    assert clock.sleeps[-1] == pytest.approx(client.settings.transient_base_wait)


def test_transient_backoff_is_exponential_and_bounded():
    client, clock, _ = make([httpx.Response(503)] * 3 + [httpx.Response(200, json=OK)], max_attempts_per_request=4)
    client.query(URL, {})
    waits = [s for s in clock.sleeps if s >= client.settings.transient_base_wait]
    assert waits == [5.0, 10.0, 20.0]


def test_timeout_exhaustion_raises_transient():
    client, _, seen = make([httpx.ReadTimeout("t")] * 4)
    with pytest.raises(TransientError) as exc:
        client.query(URL, {})
    assert exc.value.category == "timeout" and len(seen) == 4


@pytest.mark.parametrize("resp", [
    httpx.Response(400, content=b"bad"),
    httpx.Response(403, content=b"forbidden"),
    httpx.Response(200, json={"error": {"code": 400, "message": "Invalid query"}}),
])
def test_permanent_errors_not_retried(resp):
    client, _, seen = make([resp, httpx.Response(200, json=OK)])
    with pytest.raises(PermanentError):
        client.query(URL, {})
    assert len(seen) == 1 and client.stats.retries == 0


# ── circuit breaker ──────────────────────────────────────────────────────
def test_breaker_opens_after_consecutive_failures_and_half_opens_after_cooldown():
    client, clock, seen = make([httpx.Response(503)] * 30, max_attempts_per_request=1, breaker_threshold=3,
                               breaker_cooldown_seconds=120)
    for _ in range(3):
        with pytest.raises(TransientError):
            client.query(URL, {})
    assert client.circuit_open
    sent = len(seen)
    with pytest.raises(CircuitOpenError):
        client.query(URL, {})
    assert len(seen) == sent and client.stats.circuit_rejections == 1
    clock.t += 121  # cooldown elapsed -> one probe allowed
    with pytest.raises(TransientError):
        client.query(URL, {})
    assert len(seen) == sent + 1 and client.circuit_open


def test_breaker_closes_on_successful_probe():
    client, clock, seen = make([httpx.Response(503)] * 3 + [httpx.Response(200, json=OK)],
                               max_attempts_per_request=1, breaker_threshold=3)
    for _ in range(3):
        with pytest.raises(TransientError):
            client.query(URL, {})
    clock.t += 1000
    assert client.query(URL, {}) == OK
    assert not client.circuit_open


# ── pacing / pagination / request shape ─────────────────────────────────
def test_pacing_between_requests():
    client, clock, _ = make([], request_interval=2.0)
    start = clock.t
    for _ in range(3):
        client.query(URL, {})
    assert clock.t - start == pytest.approx(4.0)  # two gaps for three requests


def test_query_all_paginates_and_forces_json_without_geometry():
    def page(request):
        off = int(request.url.params["resultOffset"])
        feats = [{"attributes": {"i": i}} for i in range(off, min(off + 2, 5))]
        return httpx.Response(200, json={"features": feats, "exceededTransferLimit": off + 2 < 5})

    client, _, seen = make([page] * 3, page_size=2)
    feats = client.query_all(URL, {"where": "1=1"})
    assert [f["attributes"]["i"] for f in feats] == [0, 1, 2, 3, 4]
    assert all(r.url.params["f"] == "json" and r.url.params["returnGeometry"] == "false" for r in seen)
    assert client.stats.pages == 3


def test_exceeded_limit_with_empty_page_is_error():
    client, _, _ = make([httpx.Response(200, json={"features": [], "exceededTransferLimit": True})] * 5)
    with pytest.raises(TransientError):
        client.query_all(URL, {})
