import json
import logging

import pytest
import requests

from common import es_logging
from common.es_logging import ElasticsearchLogHandler


@pytest.fixture
def handler():
    h = ElasticsearchLogHandler("http://es:9200/", "pipeline-logs", "unit-test")
    h._stop.set()  # no background flushing during the test
    yield h
    h._buffer.clear()


def record(msg, level=logging.INFO, exc_info=None):
    return logging.LogRecord("svc.logger", level, __file__, 1, msg, None, exc_info)


def test_flush_sends_one_bulk_request(handler, monkeypatch):
    sent = []

    class Resp:
        def raise_for_status(self):
            pass

    monkeypatch.setattr(
        es_logging.requests,
        "post",
        lambda url, data, headers, timeout: sent.append((url, data)) or Resp(),
    )
    handler.emit(record("hello"))
    handler.emit(record("world", logging.WARNING))
    handler.flush()

    assert len(sent) == 1
    url, body = sent[0]
    assert url == "http://es:9200/_bulk"
    lines = [json.loads(line) for line in body.decode().strip().split("\n")]
    assert lines[0] == {"index": {"_index": "pipeline-logs"}}
    assert lines[1]["message"] == "hello" and lines[1]["service"] == "unit-test"
    assert lines[3]["level"] == "WARNING" and lines[3]["logger"] == "svc.logger"
    assert handler._buffer == []


def test_exception_is_included(handler):
    try:
        raise ValueError("boom")
    except ValueError:
        import sys

        doc = handler.to_doc(record("failed", logging.ERROR, sys.exc_info()))
    assert "ValueError: boom" in doc["exception"]


def test_es_down_drops_batch_without_raising(handler, monkeypatch, capsys):
    def down(*args, **kwargs):
        raise requests.ConnectionError("refused")

    monkeypatch.setattr(es_logging.requests, "post", down)
    handler.emit(record("lost"))
    handler.flush()
    handler.emit(record("lost too"))
    handler.flush()

    assert capsys.readouterr().err.count("dropping logs") == 1  # warned once, not per batch
