"""Batch steps called by the Airflow DAG (one subcommand = one task).

    python -m batch.cli load-pings --date 2026-12-15   # landing NDJSON -> Mongo raw pings
    python -m batch.cli extract    --date 2026-12-15   # OpenBus plan/actual/routes -> Mongo
    python -m batch.cli check      --date 2026-12-15   # data quality checks on the warehouse

Without --date the previous Israel-local day is used. Every step is idempotent, so a task
can be retried or a day re-run safely.
"""

from __future__ import annotations

import argparse
import logging
from collections import Counter
from datetime import date, datetime, timedelta
from pathlib import Path

import psycopg2
from pymongo import MongoClient
from pymongo.database import Database

from batch import openbus, quality, raw_zone
from common import config
from common.http import http_session

log = logging.getLogger("batch.cli")


def default_day() -> date:
    return datetime.now(openbus.ISRAEL_TZ).date() - timedelta(days=1)


def raw_db() -> Database:
    return MongoClient(config.MONGO_URI)[config.MONGO_RAW_DB]


def load_pings(day: date) -> None:
    files = raw_zone.landing_files(Path(config.LANDING_DIR), config.TRANSIT_TOPIC, day)
    stats: Counter[str] = Counter()
    docs = list(raw_zone.read_pings(files, day, stats))
    raw_zone.upsert_many(raw_db()["vehicle_pings"], docs)
    log.info("Pings for %s from %d landing file(s): %s", day, len(files), dict(stats))


def extract(day: date) -> None:
    db = raw_db()
    lines = raw_zone.top_lines(db["vehicle_pings"], day, config.BATCH_MAX_LINES)
    if not lines:
        raise SystemExit(
            f"No GPS pings with line_ref for {day}: run load-pings first, or the stream "
            "was not running that day."
        )
    log.info("Analysing the %d busiest lines of %s", len(lines), day)

    session = http_session(retries=3)
    sources = [
        ("gtfs_rides", openbus.fetch_planned_rides, "id"),
        ("siri_rides", openbus.fetch_actual_rides, "id"),
        ("gtfs_routes", openbus.fetch_routes, "id"),
    ]
    for collection, fetch, id_field in sources:
        rows = fetch(session, day, lines)
        docs = raw_zone.to_raw_docs(rows, id_field, day, f"stride{collection}")
        raw_zone.upsert_many(db[collection], docs)


def check(day: date) -> None:
    conn = psycopg2.connect(
        host=config.DWH_HOST, port=config.DWH_PORT, dbname=config.DWH_DB,
        user=config.DWH_USER, password=config.DWH_PASSWORD,
    )  # fmt: skip
    try:
        results = quality.run_checks(conn, day)
    finally:
        conn.close()
    failed = [name for name, violations in results if violations]
    if failed:
        raise SystemExit(f"{len(failed)} data quality check(s) failed: {failed}")


def main() -> None:
    logging.basicConfig(
        level=config.LOG_LEVEL, format="%(asctime)s %(levelname)-7s %(name)s | %(message)s"
    )
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("step", choices=["load-pings", "extract", "check"])
    parser.add_argument("--date", type=date.fromisoformat, default=None)
    args = parser.parse_args()
    day = args.date or default_day()
    {"load-pings": load_pings, "extract": extract, "check": check}[args.step](day)


if __name__ == "__main__":
    main()
