"""Fetch the Riksbank's daily SEK exchange rates from the SWEA API.

This module deliberately has no Airflow imports: it can be unit-tested and run on its own
(``python -m fx.riksbank 2025-12-23``), and the Airflow DAG is a thin wrapper around it.

Two endpoints are used per day:

* ``CalendarDays/{day}/{day}`` says whether ``day`` is a Swedish bank day. That lets us tell
  "holiday, nothing published" (normal) apart from "bank day, not published yet" (retry later).
  The observations endpoint answers HTTP 204 in *both* cases, so it can't tell them apart alone.
* ``Observations/ByGroup/130/{day}/{day}`` returns every currency in group 130 ("Currencies
  against Swedish kronor") in one call. One call instead of one per currency, and the Riksbank
  FAQ says the ByGroup methods are not counted against the API rate limits.

Errors are split into two classes so the scheduler can react correctly:

* ``RetryableError``: timeouts, connection errors, HTTP 408/429/5xx, or a bank day whose rates
  aren't published yet. Trying again later can succeed, so Airflow should retry.
* ``PermanentError``: HTTP 400/401/403/404, unexpected data, or a configured series that isn't
  published. Retrying won't change the answer, so the task should fail immediately.

Source: Sveriges Riksbank. The rates are indicative only and must not be used for transactions.
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import logging
import os
import sys
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from typing import Any

import requests

log = logging.getLogger(__name__)

BASE_URL = "https://api.riksbank.se/swea/v1"

# Group 130 = "Currencies against Swedish kronor", published around 16:15 on Swedish bank days.
FX_GROUP_ID = 130

# The currencies we load. Each value is SEK per 1 unit of the foreign currency.
# Keep this list in sync with includes/currencies.js: the Dataform assertions
# assert_known_currencies and assert_complete_days fail if the two lists drift apart.
DEFAULT_SERIES: tuple[str, ...] = (
    "SEKEURPMI",
    "SEKUSDPMI",
    "SEKGBPPMI",
    "SEKNOKPMI",
    "SEKDKKPMI",
    "SEKCHFPMI",
    "SEKJPYPMI",
    "SEKCNYPMI",
    "SEKPLNPMI",
    "SEKCADPMI",
)

# (connect, read) timeouts in seconds. Without a timeout a request can hang forever.
TIMEOUT: tuple[float, float] = (5.0, 30.0)

# Request timeout, rate limited, or server-side trouble: worth retrying.
_RETRYABLE_STATUS = {408, 429}


class RiksbankError(Exception):
    """Base class for errors while fetching from the Riksbank API."""


class RetryableError(RiksbankError):
    """A temporary problem. Trying again later may succeed."""


class PermanentError(RiksbankError):
    """The request or the configuration is wrong. Trying again will not help."""


@dataclass(frozen=True)
class Observation:
    """One published exchange rate."""

    rate_date: dt.date
    series_id: str
    value: Decimal  # SEK per 1 unit of the foreign currency, exactly as published
    fetched_at: dt.datetime  # when we fetched it (UTC)

    def to_row(self) -> dict[str, str]:
        """A JSON row matching the BigQuery table raw.fx_observations.

        ``value`` is written as a string, so every published decimal survives unchanged; the
        Dataform staging view casts it to NUMERIC.
        """
        return {
            "rate_date": self.rate_date.isoformat(),
            "series_id": self.series_id,
            "value": str(self.value),
            "fetched_at": self.fetched_at.isoformat(),
        }


class RiksbankClient:
    """Minimal HTTP client for the SWEA API that classifies errors as retryable or not."""

    def __init__(
        self,
        api_key: str | None = None,
        session: requests.Session | None = None,
        base_url: str = BASE_URL,
        timeout: tuple[float, float] = TIMEOUT,
    ) -> None:
        self.session = session or requests.Session()
        self.base_url = base_url.rstrip("/")
        self.timeout = timeout
        self.headers = {"Accept": "application/json"}
        if api_key:
            # Without a key the API allows 5 calls/minute and 1,000/day per IP address;
            # a free registered key allows 200/minute and 30,000/week.
            self.headers["Ocp-Apim-Subscription-Key"] = api_key

    def get_json(self, path: str) -> Any | None:
        """GET ``base_url/path``. Returns the parsed JSON, or None for HTTP 204 No Content."""
        url = f"{self.base_url}/{path.lstrip('/')}"
        try:
            response = self.session.get(url, headers=self.headers, timeout=self.timeout)
        except (requests.Timeout, requests.ConnectionError) as exc:
            raise RetryableError(f"network error calling {url}: {exc}") from exc

        status = response.status_code
        if status == 204:
            return None
        if status in _RETRYABLE_STATUS or status >= 500:
            raise RetryableError(f"{url} returned HTTP {status}: {response.text[:200]}")
        if status != 200:
            raise PermanentError(f"{url} returned HTTP {status}: {response.text[:200]}")
        try:
            # parse_float=Decimal keeps "11.4985" exact instead of turning it into a binary float.
            return response.json(parse_float=Decimal)
        except ValueError as exc:
            # A truncated or garbled body is most likely a transient problem on the way.
            raise RetryableError(f"{url} returned a body that is not valid JSON") from exc

    def is_swedish_bank_day(self, day: dt.date) -> bool:
        """Ask the Riksbank's own calendar whether ``day`` is a Swedish bank day."""
        entries = self.get_json(f"CalendarDays/{day.isoformat()}/{day.isoformat()}") or []
        for entry in entries:
            if entry.get("calendarDate") == day.isoformat():
                return bool(entry["swedishBankday"])
        raise PermanentError(f"the Riksbank calendar has no entry for {day}")

    def group_observations(self, day: dt.date, group_id: int = FX_GROUP_ID) -> list[dict]:
        """All observations in ``group_id`` for ``day``; an empty list if nothing is published."""
        data = self.get_json(f"Observations/ByGroup/{group_id}/{day.isoformat()}/{day.isoformat()}")
        return list(data or [])


def fetch_daily_rates(
    day: dt.date,
    series_ids: Sequence[str] = DEFAULT_SERIES,
    client: RiksbankClient | None = None,
    now: dt.datetime | None = None,
) -> list[Observation]:
    """Return the published rates for ``day``, one per series, in ``series_ids`` order.

    Returns an empty list when ``day`` is not a Swedish bank day (weekend or holiday): that is
    the normal "no data" case, not an error.

    Raises:
        RetryableError: ``day`` is a bank day but no rates are published yet (for example the
            task ran before the 16:15 publication), or the API had a temporary problem.
        PermanentError: a configured series is missing from the publication (misspelled or
            discontinued), a value can't be parsed, or the API rejected the request.
    """
    client = client or RiksbankClient()

    if not client.is_swedish_bank_day(day):
        log.info("%s is not a Swedish bank day, so no rates are published", day)
        return []

    published: dict[str, Any] = {}
    for item in client.group_observations(day):
        if item.get("date") == day.isoformat():
            published[str(item["seriesId"]).upper()] = item.get("value")
    if not published:
        raise RetryableError(f"{day} is a Swedish bank day but no rates are published yet")

    wanted = [series_id.upper() for series_id in series_ids]
    missing = [series_id for series_id in wanted if series_id not in published]
    if missing:
        raise PermanentError(
            f"series {missing} not published in group {FX_GROUP_ID} on {day}: misspelled or "
            f"discontinued? Check {BASE_URL}/Series (seriesClosed). Example: SEKBGNPMI closed "
            "when Bulgaria adopted the euro."
        )

    fetched_at = now or dt.datetime.now(dt.UTC)
    return [
        Observation(day, series_id, _to_decimal(series_id, published[series_id]), fetched_at)
        for series_id in wanted
    ]


def _to_decimal(series_id: str, value: Any) -> Decimal:
    try:
        number = Decimal(str(value))
    except InvalidOperation as exc:
        raise PermanentError(f"{series_id}: value {value!r} is not a number") from exc
    if not number.is_finite():
        raise PermanentError(f"{series_id}: value {value!r} is not a finite number")
    return number


def to_ndjson(observations: Iterable[Observation]) -> str:
    """Newline-delimited JSON: one object per line, which BigQuery load jobs read directly."""
    return "".join(json.dumps(o.to_row(), separators=(",", ":")) + "\n" for o in observations)


def gcs_object_name(day: dt.date, prefix: str = "raw/fx") -> str:
    """Object path for one day's file.

    The path depends only on the date, so re-running a day overwrites the same object instead
    of adding a second copy (idempotent). ``date=YYYY-MM-DD`` is the Hive partition convention
    that BigQuery and Spark understand.
    """
    return f"{prefix}/date={day.isoformat()}/fx.ndjson"


def main(argv: Sequence[str] | None = None) -> int:
    """Print one day's rates as NDJSON: ``python -m fx.riksbank 2025-12-23``."""
    parser = argparse.ArgumentParser(description="Print one day's Riksbank SEK rates as NDJSON.")
    parser.add_argument("day", type=dt.date.fromisoformat, help="date as YYYY-MM-DD")
    parser.add_argument(
        "--api-key",
        default=os.environ.get("RIKSBANK_API_KEY"),
        help="Riksbank API key (default: $RIKSBANK_API_KEY; optional)",
    )
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")

    observations = fetch_daily_rates(args.day, client=RiksbankClient(api_key=args.api_key))
    sys.stdout.write(to_ndjson(observations))
    log.info("%d rates for %s", len(observations), args.day)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
