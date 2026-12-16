"""Ships Python log records to Elasticsearch (bonus 8: pipeline logs in Kibana).

Records are buffered and sent with the Bulk API from a background thread every few
seconds, so logging never blocks the pipeline. If Elasticsearch is unreachable the batch
is dropped and a single line goes to stderr - log shipping must never break the process
it observes, and must not log through `logging` itself (that would recurse).
"""

from __future__ import annotations

import atexit
import json
import logging
import sys
import threading
import traceback
from datetime import datetime, timezone

import requests

FLUSH_SEC = 5.0
MAX_BUFFER = 5000


class ElasticsearchLogHandler(logging.Handler):
    def __init__(self, es_url: str, index: str, service: str) -> None:
        super().__init__()
        self.es_url = es_url.rstrip("/")
        self.index = index
        self.service = service
        self._buffer: list[dict] = []
        self._lock = threading.Lock()
        self._stop = threading.Event()
        self._warned = False
        self._thread = threading.Thread(target=self._run, name="es-log-shipper", daemon=True)
        self._thread.start()
        atexit.register(self.close)

    def to_doc(self, record: logging.LogRecord) -> dict:
        doc = {
            "@timestamp": datetime.fromtimestamp(record.created, timezone.utc).isoformat(),
            "service": self.service,
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
        }
        if record.exc_info:
            doc["exception"] = "".join(traceback.format_exception(*record.exc_info))
        return doc

    def emit(self, record: logging.LogRecord) -> None:
        try:
            doc = self.to_doc(record)
        except Exception:
            self.handleError(record)
            return
        with self._lock:
            if len(self._buffer) < MAX_BUFFER:  # bounded: never grow memory without limit
                self._buffer.append(doc)

    def flush(self) -> None:
        with self._lock:
            batch, self._buffer = self._buffer, []
        if not batch:
            return
        lines = []
        for doc in batch:
            lines.append(json.dumps({"index": {"_index": self.index}}))
            lines.append(json.dumps(doc, ensure_ascii=False))
        try:
            requests.post(
                f"{self.es_url}/_bulk",
                data=("\n".join(lines) + "\n").encode("utf-8"),
                headers={"Content-Type": "application/x-ndjson"},
                timeout=10,
            ).raise_for_status()
        except requests.RequestException as exc:
            if not self._warned:
                print(
                    f"[es-log-shipper] dropping logs, Elasticsearch error: {exc}", file=sys.stderr
                )
                self._warned = True

    def _run(self) -> None:
        while not self._stop.wait(FLUSH_SEC):
            self.flush()

    def close(self) -> None:
        self._stop.set()
        self.flush()
        super().close()
