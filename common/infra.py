"""Shared helpers: logging, HTTP sessions, Kafka producers and the producer run loop."""

from __future__ import annotations

import logging
import signal
import threading
import time
from collections.abc import Callable

import requests
from confluent_kafka import KafkaError, Message, Producer
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from common import config


def setup_logging() -> None:
    logging.basicConfig(
        level=config.LOG_LEVEL,
        format="%(asctime)s %(levelname)-7s %(name)s | %(message)s",
    )


def http_session(retries: int = 3) -> requests.Session:
    """Session that retries connection errors, 429 and 5xx with exponential backoff.

    Public APIs (OpenBus, ThreatFox, ip-api) fail transiently; one retry layer here keeps
    the producers from dying on a single bad response.
    """
    retry = Retry(
        total=retries,
        backoff_factor=1.0,
        status_forcelist=(429, 500, 502, 503, 504),
        allowed_methods=None,  # also retry POST: our POSTs are read-only queries
        raise_on_status=False,
    )
    session = requests.Session()
    adapter = HTTPAdapter(max_retries=retry)
    session.mount("http://", adapter)
    session.mount("https://", adapter)
    return session


class DeliveryReport:
    """Counts broker acknowledgements so a producer can report what really landed in Kafka."""

    def __init__(self, logger: logging.Logger) -> None:
        self.delivered = 0
        self.failed = 0
        self._log = logger

    def __call__(self, err: KafkaError | None, msg: Message) -> None:
        if err is not None:
            self.failed += 1
            self._log.error("Delivery failed for key=%s: %s", msg.key(), err)
        else:
            self.delivered += 1


def make_producer() -> Producer:
    # Idempotence + acks=all: broker retries cannot create duplicates or lose acked writes.
    return Producer(
        {
            "bootstrap.servers": config.KAFKA_BOOTSTRAP,
            "enable.idempotence": True,
            "acks": "all",
            "linger.ms": 50,
        }
    )


def run_job(job: Callable[[], int], interval_sec: float, logger: logging.Logger) -> int:
    """Runs `job` once (interval_sec <= 0) or every `interval_sec` until SIGINT/SIGTERM.

    `job` returns the number of failed deliveries. In one-shot mode that becomes the exit
    code; in loop mode a failing run (API down, broker hiccup) is logged and retried on the
    next tick, so a long-running producer container does not die on one bad pull.
    """
    if interval_sec <= 0:
        return 1 if job() else 0

    stop = threading.Event()
    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, lambda signum, frame: stop.set())

    logger.info("Loop mode: running every %ss (Ctrl+C to stop)", interval_sec)
    while not stop.is_set():
        started = time.monotonic()
        try:
            job()
        except Exception:
            logger.exception("Run failed; will retry on the next tick")
        stop.wait(max(0.0, interval_sec - (time.monotonic() - started)))
    return 0
