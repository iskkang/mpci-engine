"""The single PortWatch (ArcGIS REST) client.

All PortWatch traffic - catalog and daily data, for MPCI and MJPI alike - goes
through ``PortWatchClient`` so that pacing, retry budgets and the circuit
breaker see every request.

Failure classes
  RateLimitError   HTTP 429, or HTTP 200 carrying {"error": {"code": 429}}
  TransientError   HTTP 5xx / 408, JSON error codes 500-504, timeouts,
                   connection errors, unparsable or truncated bodies
  PermanentError   other 4xx and JSON errors (bad query etc.) - never retried
  BudgetExhausted  run-level retry or time budget used up
  CircuitOpenError breaker is open; request was not sent
"""

from __future__ import annotations

import logging
import math
import random
import re
import time
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime

import httpx

from .config import Settings

log = logging.getLogger("portwatch.client")

_RETRY_HINT = re.compile(
    r"retry\s*after\s*(\d+(?:\.\d+)?)\s*(ms|milliseconds?|s|secs?|seconds?|m|mins?|minutes?)?\b",
    re.IGNORECASE,
)


class PortWatchError(Exception):
    kind = "error"


class RateLimitError(PortWatchError):
    kind = "rate_limited"

    def __init__(self, message: str, retry_after: float | None = None, source: str = "http"):
        super().__init__(message)
        self.retry_after = retry_after
        self.source = source


class TransientError(PortWatchError):
    kind = "transient"

    def __init__(self, message: str, category: str = "server_error"):
        super().__init__(message)
        self.category = category


class PermanentError(PortWatchError):
    kind = "permanent"


class BudgetExhausted(PortWatchError):
    kind = "budget_exhausted"


class CircuitOpenError(PortWatchError):
    kind = "circuit_open"


@dataclass
class RequestStats:
    requests_sent: int = 0
    successes: int = 0
    failed_requests: int = 0            # requests that ended in an error after retries
    rate_limited_http: int = 0
    rate_limited_json: int = 0
    server_errors: int = 0
    timeouts: int = 0
    connection_errors: int = 0
    invalid_responses: int = 0
    permanent_errors: int = 0
    retries: int = 0
    retry_wait_seconds: float = 0.0
    pacing_wait_seconds: float = 0.0
    circuit_rejections: int = 0
    breaker_opened: int = 0
    breaker_wait_seconds: float = 0.0
    pages: int = 0
    features: int = 0
    by_label: dict = field(default_factory=dict)

    def as_dict(self) -> dict:
        data = asdict(self)
        data["retry_wait_seconds"] = round(self.retry_wait_seconds, 1)
        data["pacing_wait_seconds"] = round(self.pacing_wait_seconds, 1)
        return data


class Clock:
    """Injectable clock so tests never really sleep."""

    def monotonic(self) -> float:
        return time.monotonic()

    def sleep(self, seconds: float) -> None:
        if seconds > 0:
            time.sleep(seconds)

    def now(self) -> datetime:
        return datetime.now(timezone.utc)


def parse_retry_after(raw, now: datetime | None = None) -> float | None:
    """Parse a Retry-After header. Returns seconds, or None when malformed."""
    if raw is None:
        return None
    text = str(raw).strip()
    if not text:
        return None
    try:
        seconds = float(text)
    except ValueError:
        seconds = None
    if seconds is not None:
        return seconds if math.isfinite(seconds) and seconds >= 0 else None
    try:
        when = parsedate_to_datetime(text)
    except (TypeError, ValueError, IndexError, OverflowError):
        return None
    if when is None:
        return None
    if when.tzinfo is None:
        when = when.replace(tzinfo=timezone.utc)
    now = now or datetime.now(timezone.utc)
    return max(0.0, (when - now).total_seconds())


def retry_hint_from_error(payload: dict) -> float | None:
    """Best-effort Retry-After from an ArcGIS JSON error body."""
    error = payload.get("error") if isinstance(payload, dict) else None
    hints: list[float] = []
    for source in (error or {}, payload or {}):
        if not isinstance(source, dict):
            continue
        for key in ("retryAfter", "retry_after", "retryAfterSeconds"):
            value = source.get(key)
            if isinstance(value, bool):
                continue
            try:
                number = float(value)
            except (TypeError, ValueError):
                continue
            if math.isfinite(number) and number >= 0:
                hints.append(number)
    text_parts = []
    if isinstance(error, dict):
        text_parts.append(str(error.get("message") or ""))
        details = error.get("details")
        if isinstance(details, list):
            text_parts.extend(str(d) for d in details)
        elif details:
            text_parts.append(str(details))
    for match in _RETRY_HINT.finditer(" ".join(text_parts)):
        value = float(match.group(1))
        unit = (match.group(2) or "s").lower()
        if unit.startswith("ms") or unit.startswith("milli"):
            value /= 1000.0
        elif unit.startswith("m"):
            value *= 60.0
        hints.append(value)
    return max(hints) if hints else None


class _Breaker:
    def __init__(self, threshold: int, cooldown: float, clock: Clock):
        self.threshold = threshold
        self.cooldown = cooldown
        self.clock = clock
        self.consecutive_failures = 0
        self.opened_at: float | None = None
        self.reason = ""

    def allow(self) -> bool:
        if self.opened_at is None:
            return True
        return self.clock.monotonic() - self.opened_at >= self.cooldown  # half-open probe

    def success(self) -> None:
        self.consecutive_failures = 0
        self.opened_at = None
        self.reason = ""

    def failure(self, reason: str, force_open: bool = False) -> bool:
        self.consecutive_failures += 1
        if force_open or self.consecutive_failures >= self.threshold or self.opened_at is not None:
            newly = self.opened_at is None
            self.opened_at = self.clock.monotonic()
            self.reason = reason
            return newly
        return False

    @property
    def is_open(self) -> bool:
        return self.opened_at is not None


class PortWatchClient:
    def __init__(self, settings: Settings, http: httpx.Client | None = None,
                 clock: Clock | None = None, rng: random.Random | None = None):
        self.settings = settings
        self.clock = clock or Clock()
        self.rng = rng or random.Random()
        self.http = http or httpx.Client(
            timeout=httpx.Timeout(settings.read_timeout, connect=settings.connect_timeout),
            headers={"User-Agent": "mtl-mpci-engine/2 (+portwatch-collector)"},
        )
        self.stats = RequestStats()
        self.interval = settings.request_interval
        self.retry_budget_left = settings.retry_budget
        self._started = self.clock.monotonic()
        self._next_allowed = 0.0
        self._breaker = _Breaker(settings.breaker_threshold, settings.breaker_cooldown_seconds, self.clock)
        self._probe_waits = 0

    # ── public ─────────────────────────────────────────────────────────
    @property
    def circuit_open(self) -> bool:
        return self._breaker.is_open

    def wait_for_probe(self) -> bool:
        """If the breaker is open, wait for its half-open probe when the run still has
        time for it (bounded by ``breaker_max_waits``). Returns True if a request may be sent."""
        if self._breaker.allow():
            return self._remaining_time() > 0
        if self._probe_waits >= self.settings.breaker_max_waits:
            return False
        wait = self._breaker.cooldown - (self.clock.monotonic() - self._breaker.opened_at)
        if wait + self.settings.rate_limit_min_wait > self._remaining_time():
            return False
        self._probe_waits += 1
        log.warning("PortWatch circuit open; waiting %.0fs for a probe (%d/%d)", wait, self._probe_waits,
                    self.settings.breaker_max_waits)
        self.stats.breaker_wait_seconds += max(0.0, wait)
        self.clock.sleep(max(0.0, wait))
        return True

    def can_send(self) -> bool:
        """False when the breaker is open (and not yet due for a probe) or time is up."""
        return self._breaker.allow() and self._remaining_time() > 0

    def elapsed(self) -> float:
        return self.clock.monotonic() - self._started

    def query(self, url: str, params: dict, *, label: str = "query") -> dict:
        params = {**params, "f": "json", "returnGeometry": "false"}
        # A half-open probe gets exactly one attempt; a closed breaker gets the normal retries.
        max_attempts = 1 if self._breaker.is_open else self.settings.max_attempts_per_request
        attempt = 0
        while True:
            if not self._breaker.allow():
                self.stats.circuit_rejections += 1
                raise CircuitOpenError(f"circuit open ({self._breaker.reason}); request not sent")
            if self._remaining_time() <= 0:
                raise BudgetExhausted("time budget exhausted before request")
            self._pace()
            attempt += 1
            self.stats.requests_sent += 1
            self._count_label(label)
            error, data = self._send(url, params)
            if error is None:
                self.stats.successes += 1
                self._breaker.success()
                return data
            if isinstance(error, PermanentError):
                self.stats.permanent_errors += 1
                self._fail(error, label)
                raise error
            if attempt >= max_attempts:
                self._fail(error, label, force_open=isinstance(error, RateLimitError))
                raise error
            wait = self._retry_wait(error, attempt)
            if wait is None:  # server asked for longer than we are willing to wait
                self._fail(error, label, force_open=True)
                raise error
            if self.retry_budget_left <= 0:
                self._fail(error, label, force_open=True)
                raise BudgetExhausted(f"retry budget exhausted ({error.kind}: {error})") from error
            if wait > self._remaining_time():
                self._fail(error, label, force_open=True)
                raise BudgetExhausted(f"time budget too small for {wait:.0f}s retry ({error.kind})") from error
            self.retry_budget_left -= 1
            self.stats.retries += 1
            self.stats.retry_wait_seconds += wait
            if isinstance(error, RateLimitError):
                self._slow_down()
            log.warning("PortWatch %s on %s (attempt %d/%d): %s - retrying in %.1fs",
                        error.kind, label, attempt, max_attempts, error, wait)
            self.clock.sleep(wait)
            # A retry after a wait already respects pacing; do not stack another gap.
            self._next_allowed = min(self._next_allowed, self.clock.monotonic())

    def query_all(self, url: str, params: dict, *, label: str = "query") -> list[dict]:
        """Paginate with resultOffset until exceededTransferLimit is false."""
        features: list[dict] = []
        offset = 0
        page_size = self.settings.page_size
        for _ in range(10_000):  # hard stop against a server that never ends
            data = self.query(url, {**params, "resultRecordCount": page_size, "resultOffset": offset}, label=label)
            page = data.get("features") or []
            self.stats.pages += 1
            self.stats.features += len(page)
            features.extend(page)
            if not data.get("exceededTransferLimit"):
                return features
            if not page:
                raise TransientError("exceededTransferLimit with an empty page", "invalid_response")
            offset += len(page)
        raise PermanentError("pagination did not terminate")

    def close(self) -> None:
        try:
            self.http.close()
        except Exception:  # pragma: no cover
            pass

    # ── internals ──────────────────────────────────────────────────────
    def _remaining_time(self) -> float:
        return self.settings.time_budget_seconds - self.elapsed()

    def _pace(self) -> None:
        now = self.clock.monotonic()
        wait = self._next_allowed - now
        if wait > 0:
            self.stats.pacing_wait_seconds += wait
            self.clock.sleep(wait)
        self._next_allowed = self.clock.monotonic() + self.interval

    def _slow_down(self) -> None:
        new = min(self.settings.max_request_interval,
                  max(self.interval * 2, self.settings.rate_limit_pacing_floor))
        if new > self.interval:
            log.warning("PortWatch pacing raised from %.1fs to %.1fs after rate limit", self.interval, new)
            self.interval = new

    def _count_label(self, label: str) -> None:
        self.stats.by_label[label] = self.stats.by_label.get(label, 0) + 1

    def _fail(self, error: PortWatchError, label: str, force_open: bool = False) -> None:
        self.stats.failed_requests += 1
        if self._breaker.failure(f"{label}: {error.kind}", force_open=force_open):
            self.stats.breaker_opened += 1
            log.error("PortWatch circuit breaker OPEN after %s on %s", error.kind, label)

    def _retry_wait(self, error: PortWatchError, attempt: int) -> float | None:
        jitter = self.rng.uniform(0, self.settings.jitter_seconds) if self.settings.jitter_seconds else 0.0
        if isinstance(error, RateLimitError):
            hint = error.retry_after
            if hint is not None and hint > self.settings.rate_limit_max_wait:
                return None
            base = max(hint or 0.0, self.settings.rate_limit_min_wait)
            # escalate on repeated limits inside one request
            base = max(base, self.settings.rate_limit_min_wait * (1.5 ** (attempt - 1)))
            return min(base, self.settings.rate_limit_max_wait) + jitter
        base = self.settings.transient_base_wait * (2 ** (attempt - 1))
        return min(base, self.settings.transient_max_wait) + jitter

    def _send(self, url: str, params: dict) -> tuple[PortWatchError | None, dict | None]:
        try:
            resp = self.http.get(url, params=params)
        except httpx.TimeoutException as exc:
            self.stats.timeouts += 1
            return TransientError(f"timeout: {type(exc).__name__}", "timeout"), None
        except httpx.TransportError as exc:
            self.stats.connection_errors += 1
            return TransientError(f"connection error: {type(exc).__name__}: {exc}", "connection"), None
        return self._classify(resp)

    def _classify(self, resp: httpx.Response) -> tuple[PortWatchError | None, dict | None]:
        status = resp.status_code
        if status == 429:
            self.stats.rate_limited_http += 1
            hint = parse_retry_after(resp.headers.get("Retry-After"), self.clock.now())
            try:
                body_hint = retry_hint_from_error(resp.json())
            except ValueError:
                body_hint = None
            hints = [h for h in (hint, body_hint) if h is not None]
            return RateLimitError("HTTP 429 Too Many Requests", max(hints) if hints else None, "http"), None
        if status >= 500 or status == 408:
            self.stats.server_errors += 1
            return TransientError(f"HTTP {status}", "server_error"), None
        try:
            data = resp.json()
        except ValueError:
            data = None
        if status >= 400:
            if isinstance(data, dict):
                rl = self._json_error(data)
                if isinstance(rl, RateLimitError):
                    return rl, None
            return PermanentError(f"HTTP {status}: {resp.text[:200]}"), None
        if not isinstance(data, dict):
            self.stats.invalid_responses += 1
            return TransientError("response body is not a JSON object", "invalid_response"), None
        if data.get("error"):
            return self._json_error(data), None
        features = data.get("features")
        if not isinstance(features, list):
            self.stats.invalid_responses += 1
            return TransientError("response has no features list", "invalid_response"), None
        return None, data

    def _json_error(self, data: dict) -> PortWatchError:
        error = data.get("error") or {}
        if not isinstance(error, dict):
            error = {"message": str(error)}
        try:
            code = int(error.get("code"))
        except (TypeError, ValueError):
            code = None
        text = " ".join([str(error.get("message") or "")] + [str(d) for d in (error.get("details") or [])]).lower()
        if code == 429 or "too many requests" in text or "quota exceeded" in text:
            self.stats.rate_limited_json += 1
            return RateLimitError(f"JSON 429: {error.get('message')}", retry_hint_from_error(data), "json")
        if code in (500, 502, 503, 504) or "timeout" in text or "try again" in text:
            self.stats.server_errors += 1
            return TransientError(f"JSON error {code}: {error.get('message')}", "server_error")
        return PermanentError(f"JSON error {code}: {error.get('message')} {error.get('details')}")
