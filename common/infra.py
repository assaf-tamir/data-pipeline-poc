"""Small factories for logging, HTTP sessions and Kafka producers."""

from __future__ import annotations

import logging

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
