"""OpenBus (Stride API) extraction for the daily batch: planned vs. actual rides.

    plan   : /gtfs_rides   - every ride the GTFS timetable planned for a service date
    actual : /siri_rides   - every ride the operators actually reported over SIRI
    dims   : /gtfs_routes  - line number, route name, operator (agency) per line

Everything is filtered to a set of lines (`line_refs`), because a whole day for the whole
country is tens of thousands of rides and the public API is slow.
"""

from __future__ import annotations

import logging
from collections.abc import Iterator, Sequence
from datetime import date, datetime, time, timedelta
from typing import Any
from zoneinfo import ZoneInfo

import requests

log = logging.getLogger("batch.openbus")

STRIDE_URL = "https://open-bus-stride-api.hasadna.org.il"
ISRAEL_TZ = ZoneInfo("Asia/Jerusalem")

PAGE_SIZE = 1000
LINES_PER_REQUEST = 20

# ~20 rides * ~30 stops = ~600 rows, fitting in one API page per request.
RIDES_PER_STOP_REQUEST = 20

# GTFS service days run past midnight (night rides of day D start at 00:30 on D+1), so the
# actual-rides window extends into the next morning. Matching is by gtfs_ride_id, so the
# extra hours cannot attach rides of the wrong day.
SERVICE_DAY_TAIL = timedelta(hours=4)


def service_day_window(day: date) -> tuple[datetime, datetime]:
    """[local midnight of `day`, next local midnight + tail) as timezone-aware datetimes."""
    start = datetime.combine(day, time.min, tzinfo=ISRAEL_TZ)
    end = datetime.combine(day + timedelta(days=1), time.min, tzinfo=ISRAEL_TZ)
    return start, end + SERVICE_DAY_TAIL


def chunked(items: Sequence[int], size: int) -> Iterator[list[int]]:
    for start in range(0, len(items), size):
        yield list(items[start : start + size])


def paged(
    session: requests.Session, path: str, params: dict[str, Any], page_size: int = PAGE_SIZE
) -> Iterator[dict[str, Any]]:
    """Yields every row of a Stride `/list` endpoint, following limit/offset pages."""
    offset = 0
    while True:
        resp = session.get(
            f"{STRIDE_URL}{path}",
            params={**params, "limit": page_size, "offset": offset},
            timeout=180,
        )
        resp.raise_for_status()
        rows = resp.json()
        if not isinstance(rows, list):
            raise RuntimeError(f"{path}: unexpected response {str(rows)[:200]}")
        yield from rows
        if len(rows) < page_size:
            return
        offset += page_size


def _join(line_refs: list[int]) -> str:
    return ",".join(str(ref) for ref in line_refs)


def fetch_planned_rides(
    session: requests.Session, day: date, line_refs: Sequence[int]
) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for chunk in chunked(sorted(line_refs), LINES_PER_REQUEST):
        params = {
            "gtfs_route__date_from": day.isoformat(),
            "gtfs_route__date_to": day.isoformat(),
            "gtfs_route__line_refs": _join(chunk),
        }
        rows.extend(paged(session, "/gtfs_rides/list", params))
    log.info("Planned rides (GTFS) for %s: %d", day, len(rows))
    return rows


def fetch_actual_rides(
    session: requests.Session, day: date, line_refs: Sequence[int]
) -> list[dict[str, Any]]:
    # Filtering siri_rides by gtfs_route__date times out on the API side; the scheduled
    # start time is indexed and fast.
    start, end = service_day_window(day)
    rows: list[dict[str, Any]] = []
    for chunk in chunked(sorted(line_refs), LINES_PER_REQUEST):
        params = {
            "scheduled_start_time_from": start.isoformat(),
            "scheduled_start_time_to": end.isoformat(),
            "siri_route__line_refs": _join(chunk),
        }
        rows.extend(paged(session, "/siri_rides/list", params))
    log.info("Actual rides (SIRI) for %s: %d", day, len(rows))
    return rows


def fetch_routes(
    session: requests.Session, day: date, line_refs: Sequence[int]
) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for chunk in chunked(sorted(line_refs), LINES_PER_REQUEST * 2):
        params = {
            "date_from": day.isoformat(),
            "date_to": day.isoformat(),
            "line_refs": _join(chunk),
        }
        rows.extend(paged(session, "/gtfs_routes/list", params))
    log.info("GTFS routes for %s: %d", day, len(rows))
    return rows


# def fetch_planned_ride_stops(
#     session: requests.Session, day: date, gtfs_ride_ids: Sequence[int]
# ) -> list[dict[str, Any]]:
#     rows: list[dict[str, Any]] = []
#     for chunk in chunked(sorted(gtfs_ride_ids), RIDES_PER_STOP_REQUEST):
#         params = {"gtfs_ride_ids": _join(chunk)}
#         rows.extend(paged(session, "/gtfs_ride_stops/list", params))
#     log.info("Planned ride stops (GTFS) for %s: %d", day, len(rows))
#     return rows
def fetch_planned_ride_stops(
    session: requests.Session, day: date, gtfs_ride_ids: Sequence[int]
) -> list[dict[str, Any]]:
    # Stride requires an arrival_time window on /gtfs_ride_stops/list for partition pruning.
    start, end = service_day_window(day)
    rows: list[dict[str, Any]] = []
    for chunk in chunked(sorted(gtfs_ride_ids), RIDES_PER_STOP_REQUEST):
        params = {
            "gtfs_ride_ids": _join(chunk),
            "arrival_time_from": start.isoformat(),
            "arrival_time_to": end.isoformat(),
        }
        rows.extend(paged(session, "/gtfs_ride_stops/list", params))
    log.info("Planned ride stops (GTFS) for %s: %d", day, len(rows))
    return rows


def fetch_actual_ride_stops(
    session: requests.Session, day: date, siri_ride_ids: Sequence[int]
) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for chunk in chunked(sorted(siri_ride_ids), RIDES_PER_STOP_REQUEST):
        params = {"siri_ride_ids": _join(chunk)}
        rows.extend(paged(session, "/siri_ride_stops/list", params))
    log.info("Actual ride stops (SIRI) for %s: %d", day, len(rows))
    return rows
