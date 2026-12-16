"""Sink: Kafka (transit.buses, cyber.threats) -> Elasticsearch via the Bulk API.

Delivery is at-least-once: auto-commit is off and offsets are committed only after
Elasticsearch accepted the whole batch. If the process dies between the bulk write and
the commit, the batch is read again; deterministic `_id`s turn the replay into an
overwrite instead of a duplicate.

Messages that can never be indexed (invalid JSON, missing id, mapping errors) are sent
to the DLQ topic with the reason, so one bad record neither blocks the stream nor
disappears silently.
"""

from __future__ import annotations

import json
import logging
import signal
import time
from collections import Counter
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timezone
from types import FrameType
from typing import Any

import requests
from confluent_kafka import Consumer, KafkaError

from common import config
from common.infra import make_producer, setup_logging

log = logging.getLogger("es_consumer")

TOPIC_TO_INDEX = {
    config.TRANSIT_TOPIC: config.TRANSIT_INDEX,
    config.CYBER_TOPIC: config.CYBER_INDEX,
}

BULK_ATTEMPTS = 5
RETRYABLE_STATUS = {429, 500, 502, 503, 504}

_running = True


@dataclass
class Doc:
    topic: str
    index: str
    doc_id: str
    payload: dict[str, Any]


DeadLetter = Callable[[str, bytes, str], None]


def build_doc_id(topic: str, payload: dict[str, Any]) -> str:
    """Stable `_id`: re-sending the same event updates the document instead of adding one."""
    if topic == config.TRANSIT_TOPIC:
        vehicle_id, ts = payload.get("vehicle_id"), payload.get("timestamp")
        if not vehicle_id or not ts:
            raise ValueError("transit event without vehicle_id/timestamp")
        return f"{vehicle_id}_{ts}".replace(":", "-").replace("+", "_")
    ioc_id = payload.get("ioc_id")
    if not ioc_id:
        raise ValueError("cyber event without ioc_id")
    return str(ioc_id)


def parse_message(topic: str, value: bytes) -> Doc:
    """Kafka message -> Doc. Raises ValueError for anything that must go to the DLQ."""
    if topic not in TOPIC_TO_INDEX:
        raise ValueError(f"unexpected topic {topic!r}")
    try:
        payload = json.loads(value.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ValueError(f"invalid JSON: {exc}") from exc
    if not isinstance(payload, dict):
        raise ValueError("payload is not a JSON object")
    return Doc(topic, TOPIC_TO_INDEX[topic], build_doc_id(topic, payload), payload)


def bulk_body(docs: list[Doc]) -> bytes:
    lines = []
    for doc in docs:
        lines.append(json.dumps({"index": {"_index": doc.index, "_id": doc.doc_id}}))
        lines.append(json.dumps(doc.payload, ensure_ascii=False))
    return ("\n".join(lines) + "\n").encode("utf-8")


def _post_bulk(session: requests.Session, docs: list[Doc]) -> dict[str, Any]:
    """One Bulk request, retried on transport errors and 429/5xx. Raises when out of attempts."""
    for attempt in range(1, BULK_ATTEMPTS + 1):
        try:
            resp = session.post(
                f"{config.ES_URL}/_bulk",
                data=bulk_body(docs),
                headers={"Content-Type": "application/x-ndjson"},
                timeout=30,
            )
            if resp.status_code not in RETRYABLE_STATUS:
                resp.raise_for_status()
                result: dict[str, Any] = resp.json()
                return result
            reason = f"HTTP {resp.status_code}"
        except (requests.ConnectionError, requests.Timeout) as exc:
            reason = str(exc)
        if attempt < BULK_ATTEMPTS:
            delay = 2 ** (attempt - 1)
            log.warning(
                "Bulk attempt %d/%d failed (%s), retry in %ss",
                attempt,
                BULK_ATTEMPTS,
                reason,
                delay,
            )
            time.sleep(delay)
    raise RuntimeError(f"Elasticsearch bulk failed after {BULK_ATTEMPTS} attempts")


def flush(session: requests.Session, docs: list[Doc], dead_letter: DeadLetter) -> Counter[str]:
    """Indexes `docs`; returns how many were stored per topic.

    Items rejected with 429 are retried; other per-item errors (e.g. a mapping conflict)
    are permanent and go to the DLQ. Raises if Elasticsearch stays unreachable, so the
    caller does not commit offsets for a batch that was not written.
    """
    pending = list(docs)
    stored: Counter[str] = Counter()
    for attempt in range(1, BULK_ATTEMPTS + 1):
        result = _post_bulk(session, pending)
        retry: list[Doc] = []
        for doc, item in zip(pending, result.get("items", []), strict=True):
            outcome = item.get("index", {})
            error = outcome.get("error")
            if error is None:
                stored[doc.topic] += 1
            elif outcome.get("status") == 429:
                retry.append(doc)
            else:
                dead_letter(doc.topic, json.dumps(doc.payload).encode("utf-8"), json.dumps(error))
        if not retry:
            return stored
        pending = retry
        log.warning("%d docs rejected with 429, retry %d/%d", len(retry), attempt, BULK_ATTEMPTS)
        time.sleep(2 ** (attempt - 1))
    raise RuntimeError(f"{len(pending)} docs still rejected after {BULK_ATTEMPTS} attempts")


def _stop(signum: int, frame: FrameType | None) -> None:
    global _running
    _running = False


def run_consumer() -> None:
    setup_logging()
    signal.signal(signal.SIGINT, _stop)
    signal.signal(signal.SIGTERM, _stop)

    consumer = Consumer(
        {
            "bootstrap.servers": config.KAFKA_BOOTSTRAP,
            "group.id": config.CONSUMER_GROUP,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    consumer.subscribe(list(TOPIC_TO_INDEX))
    dlq = make_producer()
    session = requests.Session()

    counts: Counter[str] = Counter()
    dlq_count = 0

    def dead_letter(topic: str, value: bytes, reason: str) -> None:
        nonlocal dlq_count
        dlq_count += 1
        log.warning("DLQ <- %s: %s", topic, reason[:200])
        envelope = {
            "source_topic": topic,
            "error": reason,
            "failed_at": datetime.now(timezone.utc).isoformat(),
            "raw_value": value.decode("utf-8", errors="replace"),
        }
        dlq.produce(config.DLQ_TOPIC, value=json.dumps(envelope, ensure_ascii=False).encode())

    buffer: list[Doc] = []
    uncommitted = 0
    last_flush = time.monotonic()

    def commit_batch() -> None:
        nonlocal uncommitted, last_flush
        if uncommitted:
            stored = flush(session, buffer, dead_letter) if buffer else Counter()
            counts.update(stored)
            dlq.flush(10)
            consumer.commit(asynchronous=False)
            log.info(
                "Committed %d msgs (%d indexed) | totals %s | DLQ %d",
                uncommitted,
                stored.total(),
                dict(counts),
                dlq_count,
            )
            buffer.clear()
            uncommitted = 0
        last_flush = time.monotonic()

    log.info("Listening to %s (Ctrl+C to stop)", list(TOPIC_TO_INDEX))
    try:
        while _running:
            msg = consumer.poll(timeout=0.5)
            if msg is not None:
                err = msg.error()
                if err is not None:
                    # A topic exists only after its producer first ran; until then this is expected.
                    is_missing_topic = err.code() == KafkaError.UNKNOWN_TOPIC_OR_PART
                    log.log(
                        logging.WARNING if is_missing_topic else logging.ERROR,
                        "Kafka: %s",
                        err.str(),
                    )
                else:
                    uncommitted += 1
                    topic, value = msg.topic() or "", msg.value() or b""
                    try:
                        buffer.append(parse_message(topic, value))
                    except ValueError as exc:
                        dead_letter(topic, value, str(exc))

            due = time.monotonic() - last_flush >= config.FLUSH_INTERVAL_SEC
            if len(buffer) >= config.BATCH_SIZE or due:
                commit_batch()
        commit_batch()
        log.info("Stopped. Totals %s | DLQ %d", dict(counts), dlq_count)
    finally:
        session.close()
        consumer.close()


if __name__ == "__main__":
    run_consumer()
