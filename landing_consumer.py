"""Sink: Kafka -> landing zone (raw NDJSON files), the input of the batch / Bronze layer.

Runs in its own consumer group, independent of the Elasticsearch sink: if Elasticsearch
is down the raw history is still kept, and any downstream layer can be rebuilt from it.

Layout (dt/hour = UTC time the batch was written, i.e. processing time, not event time):

    data/landing/topic=<topic>/dt=YYYY-MM-DD/hour=HH/part-p<partition>-o<first>-o<last>.ndjson

Delivery is at-least-once:
  1. each batch is written to `*.tmp`, fsynced and atomically renamed (`os.replace`);
  2. only then are the offsets committed.
A crash between (1) and (2) re-reads the batch. The file name is the offset range of one
partition and the Kafka log is immutable, so the same name always gets the same content:
a replay overwrites the file instead of duplicating it. Duplicates of the same event
across different files are still possible and must be removed downstream (Silver).
"""

from __future__ import annotations

import logging
import os
import signal
import time
from datetime import datetime, timezone
from pathlib import Path
from types import FrameType

from confluent_kafka import Consumer, KafkaError

from common import config
from common.infra import setup_logging

log = logging.getLogger("landing_consumer")

LANDING_DIR = Path(os.getenv("LANDING_DIR", "data/landing"))
LANDING_GROUP = os.getenv("LANDING_GROUP", "poc-landing-sink")
BATCH_MAX_MESSAGES = int(os.getenv("LANDING_BATCH_MAX_MESSAGES", "500"))
BATCH_MAX_SECONDS = float(os.getenv("LANDING_BATCH_MAX_SECONDS", "30"))

Record = tuple[int, int, bytes]  # (partition, offset, value)

_running = True


def landing_path(
    base: Path,
    topic: str,
    written_at: datetime,
    partition: int,
    first_offset: int,
    last_offset: int,
) -> Path:
    """Deterministic file path: the same offset range always maps to the same file."""
    utc = written_at.astimezone(timezone.utc)
    name = f"part-p{partition}-o{first_offset:012d}-o{last_offset:012d}.ndjson"
    return base / f"topic={topic}" / f"dt={utc:%Y-%m-%d}" / f"hour={utc:%H}" / name


def _atomic_write(path: Path, lines: list[bytes]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    try:
        with open(tmp, "wb") as f:
            for line in lines:
                f.write(line.rstrip(b"\n") + b"\n")
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, path)
    finally:
        tmp.unlink(missing_ok=True)


def write_batch(base: Path, written_at: datetime, batch: dict[str, list[Record]]) -> list[Path]:
    """Writes one file per (topic, partition), records sorted by offset. Returns the files.

    Values are stored exactly as received (no parsing), so even a malformed message is kept
    for later inspection instead of being lost at the edge.
    """
    written = []
    for topic, records in batch.items():
        by_partition: dict[int, list[tuple[int, bytes]]] = {}
        for partition, offset, value in records:
            by_partition.setdefault(partition, []).append((offset, value))
        for partition, items in by_partition.items():
            items.sort()
            path = landing_path(base, topic, written_at, partition, items[0][0], items[-1][0])
            _atomic_write(path, [value for _, value in items])
            written.append(path)
    return written


def _stop(signum: int, frame: FrameType | None) -> None:
    global _running
    _running = False


def run_consumer() -> None:
    setup_logging()
    signal.signal(signal.SIGINT, _stop)
    signal.signal(signal.SIGTERM, _stop)

    topics = [config.TRANSIT_TOPIC, config.CYBER_TOPIC]
    consumer = Consumer(
        {
            "bootstrap.servers": config.KAFKA_BOOTSTRAP,
            "group.id": LANDING_GROUP,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    consumer.subscribe(topics)

    batch: dict[str, list[Record]] = {}
    pending = 0
    batch_started = time.monotonic()

    def commit_batch() -> None:
        nonlocal pending, batch_started
        if pending:
            files = write_batch(LANDING_DIR, datetime.now(timezone.utc), batch)
            consumer.commit(asynchronous=False)
            log.info("Landed %d msgs in %d file(s), offsets committed", pending, len(files))
            batch.clear()
            pending = 0
        batch_started = time.monotonic()

    log.info("Landing %s into %s (Ctrl+C to stop)", topics, LANDING_DIR.resolve())
    try:
        while _running:
            msg = consumer.poll(timeout=1.0)
            if msg is not None:
                err = msg.error()
                if err is not None:
                    is_missing_topic = err.code() == KafkaError.UNKNOWN_TOPIC_OR_PART
                    log.log(logging.WARNING if is_missing_topic else logging.ERROR,
                            "Kafka: %s", err.str())  # fmt: skip
                else:
                    record = (msg.partition() or 0, msg.offset() or 0, msg.value() or b"")
                    batch.setdefault(msg.topic() or "unknown", []).append(record)
                    pending += 1

            if pending >= BATCH_MAX_MESSAGES or (
                time.monotonic() - batch_started >= BATCH_MAX_SECONDS
            ):
                commit_batch()
        commit_batch()
    finally:
        consumer.close()


if __name__ == "__main__":
    run_consumer()
