import pytest

from portwatch.config import ConfigError, Settings


def test_defaults_valid():
    s = Settings.from_env({})
    assert s.request_interval == 2.0 and s.max_attempts_per_request == 4


def test_env_overrides_and_legacy_names():
    s = Settings.from_env({"PORTWATCH_REQUEST_INTERVAL": "5", "PORTWATCH_LOOKBACK_DAYS": "300", "MPCI_PERIOD_DAYS": "7",
                           "PORTWATCH_DAILY_URL": "http://127.0.0.1:1/q"})
    assert (s.request_interval, s.mpci_lookback_days, s.mpci_period_days) == (5.0, 300, 7)
    assert s.daily_url == "http://127.0.0.1:1/q"


@pytest.mark.parametrize("env", [
    {"PORTWATCH_REQUEST_INTERVAL": "fast"},
    {"PORTWATCH_REQUEST_INTERVAL": "-1"},
    {"PORTWATCH_REQUEST_INTERVAL": "nan"},
    {"PORTWATCH_MAX_ATTEMPTS_PER_REQUEST": "0"},
    {"PORTWATCH_PAGE_SIZE": "5000"},
    {"PORTWATCH_RATE_LIMIT_MAX_WAIT": "10"},
])
def test_invalid_values_fail_fast(env):
    with pytest.raises(ConfigError):
        Settings.from_env(env)
