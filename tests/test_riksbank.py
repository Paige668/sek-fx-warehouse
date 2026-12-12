"""Unit tests for fx.riksbank. All HTTP traffic is faked with `responses`; no network needed."""

from __future__ import annotations

import datetime as dt
import json
from decimal import Decimal
from pathlib import Path

import pytest
import requests
import responses

from fx import riksbank

FIXTURES = Path(__file__).parent / "fixtures"
BASE = riksbank.BASE_URL

BANK_DAY = dt.date(2025, 12, 23)  # fixture recorded from the real API for this day
HOLIDAY = dt.date(2025, 12, 24)  # Christmas Eve: not a Swedish bank day
NOW = dt.datetime(2025, 12, 23, 16, 30, tzinfo=dt.UTC)


def calendar_url(day: dt.date) -> str:
    return f"{BASE}/CalendarDays/{day}/{day}"


def group_url(day: dt.date) -> str:
    return f"{BASE}/Observations/ByGroup/130/{day}/{day}"


def calendar_body(day: dt.date, bank_day: bool) -> list[dict]:
    return [
        {
            "calendarDate": day.isoformat(),
            "swedishBankday": bank_day,
            "weekYear": 2025,
            "weekNumber": 52,
            "quarterNumber": 4,
            "ultimo": False,
        }
    ]


@pytest.fixture
def api():
    """Fake HTTP layer. Any request that wasn't registered raises a ConnectionError."""
    with responses.RequestsMock(assert_all_requests_are_fired=True) as mock:
        yield mock


@pytest.fixture
def group_fixture() -> str:
    return (FIXTURES / "bygroup_130_2025-12-23.json").read_text()


def register_bank_day(api: responses.RequestsMock, group_body: str) -> None:
    api.get(calendar_url(BANK_DAY), json=calendar_body(BANK_DAY, True))
    api.get(group_url(BANK_DAY), body=group_body, content_type="application/json")


# --- the normal cases -------------------------------------------------------------------


def test_bank_day_returns_one_observation_per_configured_series(api, group_fixture):
    register_bank_day(api, group_fixture)

    observations = riksbank.fetch_daily_rates(BANK_DAY, now=NOW)

    assert [o.series_id for o in observations] == list(riksbank.DEFAULT_SERIES)
    assert all(o.rate_date == BANK_DAY and o.fetched_at == NOW for o in observations)
    by_series = {o.series_id: o.value for o in observations}
    # Exact decimals, as published (no binary-float noise such as 0.058839999999).
    assert by_series["SEKEURPMI"] == Decimal("10.82")
    assert by_series["SEKJPYPMI"] == Decimal("0.05884")
    assert by_series["SEKUSDPMI"] == Decimal("9.18038")


def test_holiday_returns_no_rows_and_does_not_ask_for_observations(api):
    api.get(calendar_url(HOLIDAY), json=calendar_body(HOLIDAY, False))

    assert riksbank.fetch_daily_rates(HOLIDAY) == []
    assert len(api.calls) == 1  # only the calendar was asked


def test_series_ids_are_case_insensitive(api, group_fixture):
    register_bank_day(api, group_fixture)

    observations = riksbank.fetch_daily_rates(BANK_DAY, series_ids=["sekeurpmi"], now=NOW)

    assert [(o.series_id, o.value) for o in observations] == [("SEKEURPMI", Decimal("10.82"))]


def test_rows_for_other_dates_are_ignored(api):
    api.get(calendar_url(BANK_DAY), json=calendar_body(BANK_DAY, True))
    api.get(
        group_url(BANK_DAY),
        json=[
            {"seriesId": "SEKEURPMI", "date": "2025-12-22", "value": 10.856},
            {"seriesId": "SEKEURPMI", "date": "2025-12-23", "value": 10.82},
        ],
    )

    observations = riksbank.fetch_daily_rates(BANK_DAY, series_ids=["SEKEURPMI"], now=NOW)

    assert [o.rate_date for o in observations] == [BANK_DAY]


# --- retryable: let Airflow try again later --------------------------------------------


def test_bank_day_without_published_rates_is_retryable(api):
    """HTTP 204 on a bank day means "not published yet" (e.g. we ran before 16:15)."""
    api.get(calendar_url(BANK_DAY), json=calendar_body(BANK_DAY, True))
    api.get(group_url(BANK_DAY), status=204)

    with pytest.raises(riksbank.RetryableError, match="no rates are published yet"):
        riksbank.fetch_daily_rates(BANK_DAY)


@pytest.mark.parametrize("status", [408, 429, 500, 502, 503, 504])
def test_rate_limit_and_server_errors_are_retryable(api, status):
    api.get(calendar_url(BANK_DAY), status=status, json={"statusCode": status})

    with pytest.raises(riksbank.RetryableError, match=f"HTTP {status}"):
        riksbank.fetch_daily_rates(BANK_DAY)


@pytest.mark.parametrize(
    "error", [requests.ConnectTimeout(), requests.ReadTimeout(), requests.ConnectionError()]
)
def test_network_errors_are_retryable(api, error):
    api.get(calendar_url(BANK_DAY), body=error)

    with pytest.raises(riksbank.RetryableError, match="network error"):
        riksbank.fetch_daily_rates(BANK_DAY)


def test_invalid_json_is_retryable(api):
    api.get(calendar_url(BANK_DAY), body="<html>gateway hiccup", content_type="text/html")

    with pytest.raises(riksbank.RetryableError, match="not valid JSON"):
        riksbank.fetch_daily_rates(BANK_DAY)


# --- permanent: fail at once, retrying won't help ---------------------------------------


@pytest.mark.parametrize("status", [400, 401, 403, 404])
def test_client_errors_are_permanent(api, status):
    api.get(calendar_url(BANK_DAY), status=status, json={"statusCode": status})

    with pytest.raises(riksbank.PermanentError, match=f"HTTP {status}"):
        riksbank.fetch_daily_rates(BANK_DAY)


def test_unknown_or_discontinued_series_is_permanent(api, group_fixture):
    register_bank_day(api, group_fixture)

    with pytest.raises(riksbank.PermanentError, match="SEKXXXPMI"):
        riksbank.fetch_daily_rates(BANK_DAY, series_ids=["SEKEURPMI", "SEKXXXPMI"])


def test_non_numeric_value_is_permanent(api):
    api.get(calendar_url(BANK_DAY), json=calendar_body(BANK_DAY, True))
    api.get(group_url(BANK_DAY), json=[{"seriesId": "SEKEURPMI", "date": "2025-12-23"}])

    with pytest.raises(riksbank.PermanentError, match="not a number"):
        riksbank.fetch_daily_rates(BANK_DAY, series_ids=["SEKEURPMI"])


def test_calendar_without_the_requested_day_is_permanent(api):
    api.get(calendar_url(BANK_DAY), status=204)

    with pytest.raises(riksbank.PermanentError, match="calendar has no entry"):
        riksbank.fetch_daily_rates(BANK_DAY)


# --- API key ------------------------------------------------------------------------


def test_api_key_is_sent_in_the_subscription_header(api):
    api.get(calendar_url(HOLIDAY), json=calendar_body(HOLIDAY, False))

    riksbank.fetch_daily_rates(HOLIDAY, client=riksbank.RiksbankClient(api_key="secret-key"))

    assert api.calls[0].request.headers["Ocp-Apim-Subscription-Key"] == "secret-key"


def test_no_subscription_header_without_a_key(api):
    api.get(calendar_url(HOLIDAY), json=calendar_body(HOLIDAY, False))

    riksbank.fetch_daily_rates(HOLIDAY, client=riksbank.RiksbankClient(api_key=None))

    assert "Ocp-Apim-Subscription-Key" not in api.calls[0].request.headers


# --- output format --------------------------------------------------------------------


def test_ndjson_has_one_json_object_per_line_with_exact_values():
    observations = [
        riksbank.Observation(BANK_DAY, "SEKEURPMI", Decimal("10.82"), NOW),
        riksbank.Observation(BANK_DAY, "SEKJPYPMI", Decimal("0.05884"), NOW),
    ]

    text = riksbank.to_ndjson(observations)

    lines = text.splitlines()
    assert text.endswith("\n") and len(lines) == 2
    assert json.loads(lines[1]) == {
        "rate_date": "2025-12-23",
        "series_id": "SEKJPYPMI",
        "value": "0.05884",
        "fetched_at": "2025-12-23T16:30:00+00:00",
    }


def test_empty_input_gives_empty_ndjson():
    assert riksbank.to_ndjson([]) == ""


def test_object_name_depends_only_on_the_date():
    """Same day -> same path, so a re-run overwrites instead of duplicating (idempotent)."""
    assert riksbank.gcs_object_name(BANK_DAY) == "raw/fx/date=2025-12-23/fx.ndjson"
    assert riksbank.gcs_object_name(BANK_DAY) == riksbank.gcs_object_name(dt.date(2025, 12, 23))
