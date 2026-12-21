import json
from collections import Counter
from datetime import date, datetime

import pytest

from batch import openbus, quality, raw_zone
from batch.openbus import ISRAEL_TZ, chunked, paged, service_day_window

DAY = date(2026, 12, 15)


class FakeResponse:
    def __init__(self, rows):
        self.rows = rows

    def raise_for_status(self):
        pass

    def json(self):
        return self.rows


class FakeSession:
    """Serves `rows` page by page and records every request's params."""

    def __init__(self, rows):
        self.rows = rows
        self.calls = []

    def get(self, url, params, timeout):
        self.calls.append((url, params))
        start = params["offset"]
        return FakeResponse(self.rows[start : start + params["limit"]])


# ---------------------------------------------------------------- openbus


def test_service_day_window_is_israel_local_with_night_tail():
    start, end = service_day_window(DAY)
    assert start == datetime(2026, 12, 15, 0, 0, tzinfo=ISRAEL_TZ)
    assert end == datetime(2026, 12, 16, 4, 0, tzinfo=ISRAEL_TZ)
    assert start.isoformat() == "2026-12-15T00:00:00+02:00"


def test_chunked():
    assert list(chunked([1, 2, 3, 4, 5], 2)) == [[1, 2], [3, 4], [5]]
    assert list(chunked([], 3)) == []


def test_paged_follows_offsets_until_a_short_page():
    session = FakeSession([{"id": i} for i in range(5)])
    rows = list(paged(session, "/x/list", {"a": 1}, page_size=2))
    assert [r["id"] for r in rows] == [0, 1, 2, 3, 4]
    assert [p["offset"] for _, p in session.calls] == [0, 2, 4]


def test_paged_stops_on_exact_multiple_with_one_empty_page():
    session = FakeSession([{"id": i} for i in range(4)])
    assert len(list(paged(session, "/x/list", {}, page_size=2))) == 4
    assert len(session.calls) == 3


def test_paged_rejects_error_payload():
    class ErrorSession(FakeSession):
        def get(self, url, params, timeout):
            return FakeResponse({"message": "statement timeout"})

    with pytest.raises(RuntimeError, match="statement timeout"):
        list(paged(ErrorSession([]), "/x/list", {}))


def test_actual_rides_query_uses_scheduled_time_window_and_line_batches(monkeypatch):
    monkeypatch.setattr(openbus, "LINES_PER_REQUEST", 2)
    session = FakeSession([])
    openbus.fetch_actual_rides(session, DAY, [5, 1, 3])
    params = [p for _, p in session.calls]
    assert [p["siri_route__line_refs"] for p in params] == ["1,3", "5"]
    assert params[0]["scheduled_start_time_from"] == "2026-12-15T00:00:00+02:00"
    assert params[0]["scheduled_start_time_to"] == "2026-12-16T04:00:00+02:00"


def test_planned_rides_query_filters_by_gtfs_date():
    session = FakeSession([])
    openbus.fetch_planned_rides(session, DAY, [7])
    url, params = session.calls[0]
    assert url.endswith("/gtfs_rides/list")
    assert params["gtfs_route__date_from"] == params["gtfs_route__date_to"] == "2026-12-15"
    assert params["gtfs_route__line_refs"] == "7"


def test_planned_ride_stops_query_batches_ids_with_arrival_window(monkeypatch):
    monkeypatch.setattr(openbus, "RIDES_PER_STOP_REQUEST", 2)
    session = FakeSession([])
    openbus.fetch_planned_ride_stops(session, DAY, [30, 10, 20])
    assert all(url.endswith("/gtfs_ride_stops/list") for url, _ in session.calls)
    params = [p for _, p in session.calls]
    assert [p["gtfs_ride_ids"] for p in params] == ["10,20", "30"]
    assert params[0]["arrival_time_from"] == "2026-12-15T00:00:00+02:00"
    assert params[0]["arrival_time_to"] == "2026-12-16T04:00:00+02:00"


def test_actual_ride_stops_query_batches_siri_ids(monkeypatch):
    monkeypatch.setattr(openbus, "RIDES_PER_STOP_REQUEST", 2)
    session = FakeSession([])
    openbus.fetch_actual_ride_stops(session, DAY, [9, 3, 6])
    assert all(url.endswith("/siri_ride_stops/list") for url, _ in session.calls)
    assert [p["siri_ride_ids"] for _, p in session.calls] == ["3,6", "9"]


# ---------------------------------------------------------------- raw zone


def test_to_raw_docs_adds_id_and_lineage_and_drops_rows_without_id():
    docs = raw_zone.to_raw_docs([{"id": 1, "x": "a"}, {"x": "no id"}], "id", DAY, "src")
    assert len(docs) == 1
    assert docs[0]["_id"] == 1
    assert docs[0]["service_date"] == "2026-12-15"
    assert docs[0]["_source"] == "src"
    assert docs[0]["x"] == "a"


def test_landing_files_scan_day_before_and_after(tmp_path):
    for dt in ("2026-12-14", "2026-12-15", "2026-12-16", "2026-12-17"):
        folder = tmp_path / "topic=transit.buses" / f"dt={dt}" / "hour=10"
        folder.mkdir(parents=True)
        (folder / "part-p0-o1-o2.ndjson").write_text("{}\n")
    files = raw_zone.landing_files(tmp_path, "transit.buses", DAY)
    assert [f.parent.parent.name for f in files] == [
        "dt=2026-12-14",
        "dt=2026-12-15",
        "dt=2026-12-16",
    ]


@pytest.mark.parametrize(
    ("timestamp", "kept"),
    [
        ("2026-12-15T10:00:00+00:00", True),
        ("2026-12-14T22:30:00+00:00", True),  # 00:30 on Dec 15 in Israel
        ("2026-12-15T22:30:00+00:00", False),  # already Dec 16 in Israel
        ("not a date", False),
    ],
)
def test_ping_doc_assigns_israel_local_service_day(timestamp, kept):
    event = {"event_id": "e1", "timestamp": timestamp, "location": {"lat": 32.0, "lon": 34.8}}
    doc = raw_zone.ping_doc(event, DAY)
    assert (doc is not None) is kept
    if kept:
        assert doc["_id"] == "e1"
        assert (doc["lat"], doc["lon"]) == (32.0, 34.8)
        assert "location" not in doc


def test_read_pings_counts_bad_lines_and_keeps_going(tmp_path):
    path = tmp_path / "part.ndjson"
    good = {"event_id": "a", "timestamp": "2026-12-15T10:00:00+00:00", "location": {}}
    other_day = {**good, "event_id": "b", "timestamp": "2026-12-20T10:00:00+00:00"}
    path.write_text("\n".join([json.dumps(good), "{broken", json.dumps(other_day), "[1]"]) + "\n")
    stats = Counter()

    docs = list(raw_zone.read_pings([path], DAY, stats))

    assert [d["_id"] for d in docs] == ["a"]
    assert stats == {"kept": 1, "bad_json": 1, "other_day_or_invalid": 2}


# ---------------------------------------------------------------- quality


def test_quality_date_key():
    assert quality.date_key(DAY) == 20261215


def test_quality_checks_fail_on_violations():
    expected = [0] * len(quality.CHECKS)
    expected[2] = 3

    class Cursor:
        def __init__(self, results):
            self.results = iter(results)

        def __enter__(self):
            return self

        def __exit__(self, *exc):
            return False

        def execute(self, sql, params):
            assert params == {"dk": 20261215}

        def fetchone(self):
            return (next(self.results),)

    class Conn:
        def cursor(self):
            return Cursor(expected)

    results = quality.run_checks(Conn(), DAY)
    assert [v for _, v in results] == expected
    assert len(results) == len(quality.CHECKS)


# ---------------------------------------------------------------- extract scope


def test_siri_rides_of_plan_keeps_only_rides_of_this_service_day():
    from batch.cli import siri_rides_of_plan

    rows = [
        {"id": 1, "gtfs_ride_id": 10, "route_gtfs_ride_id": None},  # today's plan
        {"id": 2, "gtfs_ride_id": 999, "route_gtfs_ride_id": 11},  # fallback id is today's
        {"id": 3, "gtfs_ride_id": 20, "route_gtfs_ride_id": 20},  # night tail of the next day
        {"id": 4, "gtfs_ride_id": None, "route_gtfs_ride_id": None},  # unmatched
    ]
    assert [r["id"] for r in siri_rides_of_plan(rows, {10, 11})] == [1, 2]


def test_fixed_line_set_overrides_busiest_lines(monkeypatch):
    from batch import cli

    monkeypatch.setattr(cli.config, "BATCH_LINE_REFS", [7, 3])
    monkeypatch.setattr(cli.raw_zone, "top_lines", lambda *a: pytest.fail("must not query"))
    assert cli.analysed_lines(DAY, {"vehicle_pings": None}) == [7, 3]


def test_top_lines_in_window_aggregates_all_days():
    class FakeCollection:
        def aggregate(self, pipeline):
            self.pipeline = pipeline
            return [{"_id": 5}, {"_id": 2}]

    coll = FakeCollection()
    assert raw_zone.top_lines_in_window(coll, DAY, 3, 2) == [5, 2]
    match = coll.pipeline[0]["$match"]["service_date"]["$in"]
    assert match == ["2026-12-15", "2026-12-14", "2026-12-13"]


def test_replace_day_drops_docs_of_the_previous_run(monkeypatch):
    calls = []

    class FakeCollection:
        name = "gtfs_rides"

        def delete_many(self, query):
            calls.append(("delete", query))

            class Result:
                deleted_count = 3

            return Result()

    monkeypatch.setattr(raw_zone, "upsert_many", lambda coll, docs: calls.append(("upsert", docs)))
    raw_zone.replace_day(FakeCollection(), DAY, [{"_id": 1}])
    assert calls == [("delete", {"service_date": "2026-12-15"}), ("upsert", [{"_id": 1}])]
