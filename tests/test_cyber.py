import pytest

from poc_cyber import cyber_producer
from poc_cyber.cyber_producer import (
    build_threat_event,
    extract_ip_and_port,
    normalize_timestamp,
    severity_for,
)


@pytest.fixture(autouse=True)
def no_dns(monkeypatch):
    """Unit tests must not hit real DNS: every hostname resolves to a fixed IP."""
    monkeypatch.setattr(cyber_producer, "_resolve", lambda host: "203.0.113.7")


@pytest.mark.parametrize(
    ("ioc", "ioc_type", "expected"),
    [
        ("1.2.3.4:443", "ip:port", ("1.2.3.4", 443)),
        ("1.2.3.4:abc", "ip:port", ("1.2.3.4", None)),
        ("1.2.3.4", "ip:port", ("1.2.3.4", None)),
        ("http://5.6.7.8:8080/payload.exe", "url", ("5.6.7.8", 8080)),
        ("https://5.6.7.8/x", "url", ("5.6.7.8", None)),
        ("http://5.6.7.8:99999/", "url", ("5.6.7.8", None)),
        ("https://evil.example/x", "url", ("203.0.113.7", None)),
        ("not a url", "url", (None, None)),
        (" evil.example ", "domain", ("203.0.113.7", None)),
        ("deadbeef", "md5_hash", (None, None)),
    ],
)
def test_extract_ip_and_port(ioc, ioc_type, expected):
    assert extract_ip_and_port(ioc, ioc_type) == expected


def test_normalize_timestamp():
    assert normalize_timestamp("2026-12-16 07:50:16 UTC") == "2026-12-16T07:50:16Z"
    assert normalize_timestamp(None) is None
    assert normalize_timestamp("") is None


@pytest.mark.parametrize(
    ("confidence", "expected"),
    [(None, "MEDIUM"), (0, "MEDIUM"), (84, "MEDIUM"), (85, "HIGH"), (100, "HIGH")],
)
def test_severity_threshold(confidence, expected):
    assert severity_for(confidence) == expected


def test_build_threat_event_flags_cdn_and_keeps_geo():
    item = {
        "id": 42,
        "first_seen": "2026-12-16 07:50:16 UTC",
        "ioc_type": "ip:port",
        "ioc": "1.2.3.4:443",
        "threat_type": "botnet_cc",
        "malware_printable": "Cobalt Strike",
        "confidence_level": None,
    }
    geo = {"isp": "Cloudflare, Inc.", "country": "Germany", "countryCode": "DE",
           "city": "Frankfurt", "lat": 50.1, "lon": 8.6}  # fmt: skip

    event = build_threat_event(item, "1.2.3.4", 443, geo)

    assert event["ioc_id"] == "42"
    assert event["timestamp"] == "2026-12-16T07:50:16Z"
    assert event["confidence_level"] == 0
    assert event["severity"] == "MEDIUM"
    assert event["is_cdn_proxy"] is True
    assert event["location"] == {"lat": 50.1, "lon": 8.6}
