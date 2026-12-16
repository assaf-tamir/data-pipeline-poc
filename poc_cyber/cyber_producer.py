"""ThreatFox IOCs (last 24h) -> IP + GeoIP enrichment -> Kafka `cyber.threats`.

Runs once by default; `--interval N` repeats the pull every N seconds.
Requires ABUSECH_AUTH_KEY in `.env`.
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import re
import socket
from typing import Any
from urllib.parse import urlparse

import requests

from common import config
from common.http import http_session
from common.infra import DeliveryReport, make_producer, run_job, setup_logging

log = logging.getLogger("cyber_producer")

THREATFOX_URL = "https://threatfox-api.abuse.ch/api/v1/"
GEOIP_BATCH_URL = "http://ip-api.com/batch"
GEOIP_BATCH_LIMIT = 100  # ip-api.com free tier: max 100 IPs per batch request

NETWORK_IOC_TYPES = {"ip:port", "url", "domain"}
IPV4_REGEX = re.compile(r"\b(?:\d{1,3}\.){3}\d{1,3}\b")
CDN_KEYWORDS = ("cloudflare", "akamai", "fastly", "cloudfront", "incapsula", "sucuri")
HIGH_CONFIDENCE = 85


def _resolve(host: str) -> str | None:
    try:
        return socket.gethostbyname(host)
    except (socket.gaierror, UnicodeError):
        return None


def extract_ip_and_port(ioc_value: str, ioc_type: str) -> tuple[str | None, int | None]:
    if ioc_type == "ip:port":
        ip, _, port = ioc_value.rpartition(":")
        if not ip:
            return ioc_value, None
        return ip, int(port) if port.isdigit() else None
    if ioc_type == "url":
        parsed = urlparse(ioc_value)
        host = parsed.hostname
        if not host:
            return None, None
        try:
            port = parsed.port
        except ValueError:  # e.g. "http://1.2.3.4:99999/"
            port = None
        if IPV4_REGEX.fullmatch(host):
            return host, port
        return _resolve(host), port
    if ioc_type == "domain":
        return _resolve(ioc_value.strip()), None
    return None, None


def fetch_geoip_batch(session: requests.Session, ips: list[str]) -> dict[str, dict]:
    if not ips:
        return {}
    resp = session.post(
        GEOIP_BATCH_URL,
        json=ips[:GEOIP_BATCH_LIMIT],
        params={"fields": "status,query,country,countryCode,city,isp,lat,lon"},
        timeout=20,
    )
    resp.raise_for_status()
    return {item["query"]: item for item in resp.json() if item.get("status") == "success"}


def normalize_timestamp(ts: str | None) -> str | None:
    """ThreatFox "2026-12-16 07:50:16 UTC" -> ISO-8601 "2026-12-16T07:50:16Z"."""
    if not ts:
        return None
    return ts.replace(" UTC", "Z").replace(" ", "T")


def severity_for(confidence: int | None) -> str:
    return "HIGH" if (confidence or 0) >= HIGH_CONFIDENCE else "MEDIUM"


def build_threat_event(
    item: dict[str, Any], ip: str, port: int | None, geo: dict[str, Any]
) -> dict[str, Any]:
    isp = geo.get("isp") or ""
    confidence = item.get("confidence_level") or 0
    return {
        "ioc_id": str(item.get("id")),
        "timestamp": normalize_timestamp(item.get("first_seen")),
        "ioc_type": item.get("ioc_type"),
        "raw_ioc": item.get("ioc"),
        "attacker_ip": ip,
        "target_port": port,
        "threat_type": item.get("threat_type"),
        "malware_family": item.get("malware_printable"),
        "confidence_level": confidence,
        "severity": severity_for(confidence),
        "is_cdn_proxy": any(cdn in isp.lower() for cdn in CDN_KEYWORDS),
        "country": geo.get("country"),
        "country_code": geo.get("countryCode"),
        "city": geo.get("city"),
        "isp": isp,
        "location": {"lat": float(geo["lat"]), "lon": float(geo["lon"])},
    }


def run_producer(max_events: int = 150) -> int:
    """One pull -> Kafka. Returns the number of events the broker did not acknowledge."""
    if not config.ABUSECH_AUTH_KEY:
        raise SystemExit("Missing ABUSECH_AUTH_KEY in .env (free key: https://auth.abuse.ch/)")

    session = http_session()
    producer = make_producer()
    report = DeliveryReport(log)

    resp = session.post(
        THREATFOX_URL,
        headers={"Auth-Key": config.ABUSECH_AUTH_KEY},
        json={"query": "get_iocs", "days": 1},
        timeout=30,
    )
    resp.raise_for_status()
    raw_iocs = resp.json().get("data") or []
    log.info("Fetched %d raw IOCs from ThreatFox", len(raw_iocs))

    parsed_items = []
    for item in raw_iocs:
        if item.get("ioc_type") not in NETWORK_IOC_TYPES:
            continue
        ip, port = extract_ip_and_port(item.get("ioc", ""), item["ioc_type"])
        if ip:
            parsed_items.append((item, ip, port))
        if len(parsed_items) >= max_events:
            break

    unique_ips = list(dict.fromkeys(ip for _, ip, _ in parsed_items))
    log.info("Resolving GeoIP for %d unique IPs", min(len(unique_ips), GEOIP_BATCH_LIMIT))
    geo_lookup = fetch_geoip_batch(session, unique_ips)

    skipped = 0
    for item, ip, port in parsed_items:
        geo = geo_lookup.get(ip)
        if not geo:
            skipped += 1
            continue
        event = build_threat_event(item, ip, port, geo)
        producer.produce(
            topic=config.CYBER_TOPIC,
            key=ip.encode("utf-8"),
            value=json.dumps(event, ensure_ascii=False).encode("utf-8"),
            on_delivery=report,
        )
        producer.poll(0)

    producer.flush(30)
    log.info(
        "[OK] Produced %d events to '%s' (skipped without GeoIP: %d, failed: %d)",
        report.delivered, config.CYBER_TOPIC, skipped, report.failed,
    )  # fmt: skip
    return report.failed


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--interval",
        type=float,
        default=float(os.getenv("CYBER_INTERVAL_SEC", "0")),
        help="seconds between pulls; 0 = pull once and exit (default)",
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=int(os.getenv("CYBER_LIMIT", "150")),
        help="max IOCs per pull",
    )
    args = parser.parse_args()
    setup_logging()
    raise SystemExit(run_job(lambda: run_producer(args.limit), args.interval, log))


if __name__ == "__main__":
    main()
