"""Runtime settings for the PortWatch pipeline.

Every value can be overridden by an environment variable. Invalid values fail
fast at start-up instead of silently falling back, so a typo in a workflow file
cannot turn retries or pacing off.
"""

from __future__ import annotations

import math
import os
from dataclasses import dataclass, fields
from typing import Mapping

CATALOG_URL = (
    "https://services9.arcgis.com/weJ1QsnbMYJlCHdG/arcgis/rest/services"
    "/PortWatch_ports_database/FeatureServer/0/query"
)
DAILY_URL = (
    "https://services9.arcgis.com/weJ1QsnbMYJlCHdG/ArcGIS/rest/services"
    "/Daily_Ports_Data/FeatureServer/0/query"
)


class ConfigError(ValueError):
    pass


@dataclass(frozen=True)
class Settings:
    # Endpoints (overridable so tests can point at a local mock server).
    catalog_url: str = CATALOG_URL
    daily_url: str = DAILY_URL

    # Request shaping
    page_size: int = 1000
    connect_timeout: float = 15.0
    read_timeout: float = 60.0

    # Pacing: minimum gap between any two PortWatch requests. After a rate
    # limit the gap is doubled (at least to rate_limit_pacing_floor) up to
    # max_request_interval for the rest of the run.
    request_interval: float = 2.0
    rate_limit_pacing_floor: float = 10.0
    max_request_interval: float = 60.0

    # Retries
    max_attempts_per_request: int = 4          # first try + 3 retries
    retry_budget: int = 30                     # total retries for the whole run
    time_budget_seconds: float = 1500.0        # wall-clock budget for all API work
    rate_limit_min_wait: float = 60.0          # ArcGIS RU window is one minute
    rate_limit_max_wait: float = 180.0         # longer Retry-After => give up, open breaker
    transient_base_wait: float = 5.0
    transient_max_wait: float = 60.0
    jitter_seconds: float = 2.0

    # Circuit breaker
    breaker_threshold: int = 3                 # consecutive failed requests
    breaker_cooldown_seconds: float = 120.0
    breaker_max_waits: int = 2                 # times a run may wait for a half-open probe

    # Collection planning
    mpci_lookback_days: int = 400
    tail_refresh_days: int = 45                # always re-read the most recent N days (PortWatch revises ~4 weeks back)
    gap_cooldown_days: int = 7                 # do not re-ask for a confirmed source gap sooner
    max_gap_ranges_per_port: int = 4
    gap_merge_days: int = 31
    catalog_refresh_days: int = 7

    # MPCI PortWatch index
    mpci_period_days: int = 14
    mpci_max_staleness_days: int = 21

    # MJPI
    mjpi_max_staleness_days: int = 21

    # Locking
    lock_ttl_seconds: int = 2700

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> "Settings":
        env = os.environ if env is None else env
        values = {}
        for f in fields(cls):
            key = "PORTWATCH_" + f.name.upper()
            raw = env.get(key)
            if raw is None or str(raw).strip() == "":
                continue
            values[f.name] = _coerce(key, f.type, str(raw).strip())
        # Backwards compatible names used by the old scripts / secrets.
        if "mpci_lookback_days" not in values and env.get("PORTWATCH_LOOKBACK_DAYS"):
            values["mpci_lookback_days"] = _coerce("PORTWATCH_LOOKBACK_DAYS", "int", env["PORTWATCH_LOOKBACK_DAYS"])
        if "mpci_period_days" not in values and env.get("MPCI_PERIOD_DAYS"):
            values["mpci_period_days"] = _coerce("MPCI_PERIOD_DAYS", "int", env["MPCI_PERIOD_DAYS"])
        settings = cls(**values)
        settings.validate()
        return settings

    def validate(self) -> None:
        positive = [
            "page_size", "max_attempts_per_request", "breaker_threshold", "mpci_lookback_days",
            "tail_refresh_days", "mpci_period_days", "lock_ttl_seconds", "max_request_interval",
            "connect_timeout", "read_timeout", "time_budget_seconds",
        ]
        for name in positive:
            if getattr(self, name) <= 0:
                raise ConfigError(f"{name} must be > 0")
        non_negative = [
            "request_interval", "retry_budget", "rate_limit_min_wait", "rate_limit_max_wait",
            "transient_base_wait", "transient_max_wait", "jitter_seconds", "breaker_cooldown_seconds",
            "gap_cooldown_days", "breaker_max_waits", "max_gap_ranges_per_port", "gap_merge_days", "catalog_refresh_days",
            "mpci_max_staleness_days", "mjpi_max_staleness_days", "rate_limit_pacing_floor",
        ]
        for name in non_negative:
            if getattr(self, name) < 0:
                raise ConfigError(f"{name} must be >= 0")
        if self.rate_limit_max_wait < self.rate_limit_min_wait:
            raise ConfigError("rate_limit_max_wait must be >= rate_limit_min_wait")
        if self.page_size > 2000:
            raise ConfigError("page_size above the ArcGIS maxRecordCount (2000) is not supported")


def _coerce(key: str, type_name, raw: str):
    type_name = type_name if isinstance(type_name, str) else type_name.__name__
    try:
        if type_name == "int":
            value = int(raw)
        elif type_name == "float":
            value = float(raw)
            if not math.isfinite(value):
                raise ValueError("not finite")
        else:
            value = raw
    except ValueError as exc:
        raise ConfigError(f"{key}={raw!r} is not a valid {type_name}") from exc
    return value
