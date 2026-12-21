"""Raw zone (Bronze) in MongoDB: source JSON documents, stored as received plus metadata.

Every document gets a natural `_id` (the source's own id) and is written with an upsert,
so re-running a day replaces documents instead of duplicating them. `service_date` is the
partition key every downstream read filters on (indexed, see docker/mongo/init-users.js).
"""

from __future__ import annotations

import json
import logging
from collections import Counter
from collections.abc import Iterable, Iterator
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from pymongo import ReplaceOne
from pymongo.collection import Collection

from batch.openbus import ISRAEL_TZ

log = logging.getLogger("batch.raw_zone")

WRITE_BATCH = 1000


def to_raw_docs(
    rows: Iterable[dict[str, Any]], id_field: str, day: date, source: str
) -> list[dict[str, Any]]:
    """Adds `_id`, `service_date` and lineage fields; drops rows without an id."""
    ingested_at = datetime.now(timezone.utc).isoformat()
    docs = []
    for row in rows:
        if row.get(id_field) is None:
            continue
        docs.append(
            {
                **row,
                "_id": row[id_field],
                "service_date": day.isoformat(),
                "_source": source,
                "_ingested_at": ingested_at,
            }
        )
    return docs


def upsert_many(collection: Collection, docs: list[dict[str, Any]]) -> int:
    for start in range(0, len(docs), WRITE_BATCH):
        batch = docs[start : start + WRITE_BATCH]
        collection.bulk_write(
            [ReplaceOne({"_id": d["_id"]}, d, upsert=True) for d in batch], ordered=False
        )
    log.info("%s: upserted %d docs", collection.name, len(docs))
    return len(docs)


def replace_day(collection: Collection, day: date, docs: list[dict[str, Any]]) -> int:
    """Replaces all docs of one service date. Upserts alone would keep docs of a previous run
    that are no longer in scope (e.g. rides of lines dropped from the analysed set), and
    Spark reads the whole service date, so they would leak into the results."""
    removed = collection.delete_many({"service_date": day.isoformat()}).deleted_count
    if removed:
        log.info("%s: removed %d docs of the previous run of %s", collection.name, removed, day)
    return upsert_many(collection, docs)


# ---------------------------------------------------------------- landing -> raw pings


def landing_files(landing_dir: Path, topic: str, day: date) -> list[Path]:
    """Landing folders are partitioned by *processing* date (UTC), while a service day is
    an Israel-local *event* date, so the day before and after are scanned too."""
    files: list[Path] = []
    for offset in (-1, 0, 1):
        folder = landing_dir / f"topic={topic}" / f"dt={day + timedelta(days=offset)}"
        files.extend(sorted(folder.glob("hour=*/*.ndjson")))
    return files


def ping_doc(event: dict[str, Any], day: date) -> dict[str, Any] | None:
    """Landing bus event -> raw ping document, or None if it belongs to another day."""
    ts = event.get("timestamp")
    event_id = event.get("event_id")
    if not ts or not event_id:
        return None
    try:
        local_day = datetime.fromisoformat(ts).astimezone(ISRAEL_TZ).date()
    except ValueError:
        return None
    if local_day != day:
        return None
    location = event.get("location") or {}
    doc = {k: v for k, v in event.items() if k != "location"}
    return {
        **doc,
        "_id": event_id,
        "lat": location.get("lat"),
        "lon": location.get("lon"),
        "service_date": day.isoformat(),
        "_source": "landing",
    }


def read_pings(files: Iterable[Path], day: date, stats: Counter[str]) -> Iterator[dict[str, Any]]:
    for path in files:
        with open(path, encoding="utf-8") as f:
            for line in f:
                try:
                    event = json.loads(line)
                except json.JSONDecodeError:
                    stats["bad_json"] += 1  # already in pipeline.dlq; keep going
                    continue
                doc = ping_doc(event, day) if isinstance(event, dict) else None
                if doc is None:
                    stats["other_day_or_invalid"] += 1
                    continue
                stats["kept"] += 1
                yield doc


def top_lines(collection: Collection, day: date, max_lines: int) -> list[int]:
    """The busiest lines by GPS pings - the scope of the daily analysis.

    Uses the pings of `day`; if the stream was not running that day, falls back to the most
    recent day that has pings, so a past day can still be analysed for the same lines.
    """
    source_day = day.isoformat()
    if not collection.find_one({"service_date": source_day, "line_ref": {"$ne": None}}):
        latest = collection.find_one(
            {"line_ref": {"$ne": None}}, sort=[("service_date", -1)], projection=["service_date"]
        )
        if latest is None:
            return []
        source_day = latest["service_date"]
        log.warning("No pings with line_ref on %s; using the busiest lines of %s", day, source_day)
    return _busiest(collection, [source_day], max_lines)


def top_lines_in_window(
    collection: Collection, last_day: date, days: int, max_lines: int
) -> list[int]:
    """The busiest lines over `days` days ending on `last_day`: a stable set for
    BATCH_LINE_REFS, so every day of a backfill covers the same lines."""
    service_dates = [(last_day - timedelta(days=i)).isoformat() for i in range(days)]
    return _busiest(collection, service_dates, max_lines)


def _busiest(collection: Collection, service_dates: list[str], max_lines: int) -> list[int]:
    pipeline = [
        {"$match": {"service_date": {"$in": service_dates}, "line_ref": {"$ne": None}}},
        {"$group": {"_id": "$line_ref", "pings": {"$sum": 1}}},
        {"$sort": {"pings": -1, "_id": 1}},
        {"$limit": max_lines},
    ]
    return [int(row["_id"]) for row in collection.aggregate(pipeline)]
