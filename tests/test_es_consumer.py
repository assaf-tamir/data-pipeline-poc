import json

import pytest

import es_consumer
from es_consumer import Doc, build_doc_id, bulk_body, flush, parse_message


class FakeResponse:
    def __init__(self, status_code, body=None):
        self.status_code = status_code
        self._body = body or {}

    def raise_for_status(self):
        if self.status_code >= 400:
            raise RuntimeError(f"HTTP {self.status_code}")

    def json(self):
        return self._body


class FakeSession:
    """Returns scripted responses and records the docs sent in each bulk request."""

    def __init__(self, responses):
        self.responses = list(responses)
        self.sent = []

    def post(self, url, data, headers, timeout):
        lines = data.decode("utf-8").strip().split("\n")
        self.sent.append([json.loads(line)["index"]["_id"] for line in lines[::2]])
        return self.responses.pop(0)


def items(*statuses):
    out = []
    for status in statuses:
        item = {"status": status}
        if status >= 400:
            item["error"] = {"type": "mapper_parsing_exception" if status == 400 else "es_rejected"}
        out.append({"index": item})
    return FakeResponse(200, {"errors": any(s >= 400 for s in statuses), "items": out})


def doc(doc_id, topic="cyber.threats"):
    return Doc(topic, "poc-cyber-threats", doc_id, {"ioc_id": doc_id})


@pytest.fixture(autouse=True)
def no_sleep(monkeypatch):
    monkeypatch.setattr(es_consumer.time, "sleep", lambda s: None)


def test_transit_doc_id_is_stable_and_url_safe():
    payload = {"vehicle_id": "77", "timestamp": "2026-12-16T10:00:00+02:00"}
    assert build_doc_id("transit.buses", payload) == "77_2026-12-16T10-00-00_02-00"


@pytest.mark.parametrize(
    ("topic", "payload"),
    [("transit.buses", {"vehicle_id": "77"}), ("cyber.threats", {"ioc_id": None})],
)
def test_doc_id_requires_key_fields(topic, payload):
    with pytest.raises(ValueError):
        build_doc_id(topic, payload)


@pytest.mark.parametrize(
    ("topic", "value"),
    [("cyber.threats", b"{not json"), ("cyber.threats", b"[1, 2]"), ("other.topic", b"{}")],
)
def test_parse_message_rejects_bad_input(topic, value):
    with pytest.raises(ValueError):
        parse_message(topic, value)


def test_parse_message_routes_topic_to_index():
    parsed = parse_message("cyber.threats", json.dumps({"ioc_id": 5}).encode())
    assert parsed == Doc("cyber.threats", "poc-cyber-threats", "5", {"ioc_id": 5})


def test_bulk_body_is_ndjson_with_trailing_newline():
    body = bulk_body([doc("1"), doc("2")]).decode("utf-8")
    assert body.endswith("\n")
    lines = body.strip().split("\n")
    assert [json.loads(line) for line in lines] == [
        {"index": {"_index": "poc-cyber-threats", "_id": "1"}}, {"ioc_id": "1"},
        {"index": {"_index": "poc-cyber-threats", "_id": "2"}}, {"ioc_id": "2"},
    ]  # fmt: skip


def test_flush_sends_permanent_item_errors_to_dlq():
    session = FakeSession([items(201, 400, 200)])
    dead = []

    stored = flush(session, [doc("a"), doc("b"), doc("c")], lambda *args: dead.append(args))

    assert stored["cyber.threats"] == 2
    assert [d[0] for d in dead] == ["cyber.threats"]
    assert json.loads(dead[0][1]) == {"ioc_id": "b"}
    assert "mapper_parsing_exception" in dead[0][2]


def test_flush_retries_only_items_rejected_with_429():
    session = FakeSession([items(201, 429, 201), items(201)])

    stored = flush(session, [doc("a"), doc("b"), doc("c")], lambda *args: None)

    assert stored["cyber.threats"] == 3
    assert session.sent == [["a", "b", "c"], ["b"]]


def test_flush_retries_whole_request_on_5xx():
    session = FakeSession([FakeResponse(503), items(201)])
    assert flush(session, [doc("a")], lambda *args: None)["cyber.threats"] == 1


def test_flush_raises_when_es_stays_down_so_offsets_are_not_committed():
    session = FakeSession([FakeResponse(503)] * es_consumer.BULK_ATTEMPTS)
    with pytest.raises(RuntimeError):
        flush(session, [doc("a")], lambda *args: None)
