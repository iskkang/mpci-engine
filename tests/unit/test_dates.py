from datetime import date, datetime, timezone

import pytest

from portwatch.dates import InvalidDate, normalize_obs_date
from arcgis_mock import to_epoch_ms


@pytest.mark.parametrize("value,expected", [
    (1733011200000, date(2024, 12, 1)),             # ArcGIS epoch ms (int)
    (1733011200000.0, date(2024, 12, 1)),           # epoch ms (float)
    ("1733011200000", date(2024, 12, 1)),           # epoch ms as string
    (to_epoch_ms(date(2020, 2, 29)), date(2020, 2, 29)),
    ("2026-12-04", date(2026, 12, 4)),              # ISO date
    ("2026-12-04T00:00:00Z", date(2026, 12, 4)),    # ISO timestamp, UTC
    ("2026-12-04T00:00:00.000+00:00", date(2026, 12, 4)),
    ("2026-12-04 00:00:00", date(2026, 12, 4)),     # space separator, naive
    ("2026-12-04T08:00:00+09:00", date(2026, 12, 3)),  # offset converted to UTC
    (" 2026-12-04 ", date(2026, 12, 4)),
    (date(2026, 1, 2), date(2026, 1, 2)),
    (datetime(2026, 1, 2, 23, 0, tzinfo=timezone.utc), date(2026, 1, 2)),
])
def test_valid(value, expected):
    assert normalize_obs_date(value) == expected


@pytest.mark.parametrize("value", [
    None, True, False, "", "   ", "yesterday", "2026-13-01", "2026-02-30", "12/04/2026",
    float("nan"), float("inf"), "nan", 1733011200,  # seconds, not ms -> 1970 -> out of range
    -10 ** 15, 10 ** 20, [2026, 1, 1], {"d": 1},
])
def test_invalid(value):
    with pytest.raises(InvalidDate):
        normalize_obs_date(value)


def test_str_slice_bug_regression():
    # v1 did date.fromisoformat(str(epoch_ms)[:10]) which raises for epoch values
    ms = to_epoch_ms(date(2026, 12, 4))
    assert normalize_obs_date(ms).isoformat() == "2026-12-04"
