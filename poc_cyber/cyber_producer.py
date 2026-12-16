import json
import os
import re
import socket
from urllib.parse import urlparse
import requests
from dotenv import load_dotenv
from confluent_kafka import Producer

load_dotenv()

KAFKA_BOOTSTRAP = "localhost:9092"
TOPIC = "cyber.threats"

THREATFOX_URL = "https://threatfox-api.abuse.ch/api/v1/"
GEOIP_BATCH_URL = "http://ip-api.com/batch"
AUTH_KEY = os.getenv("ABUSECH_AUTH_KEY")

IPV4_REGEX = re.compile(r"\b(?:\d{1,3}\.){3}\d{1,3}\b")
CDN_KEYWORDS = ("cloudflare", "akamai", "fastly", "cloudfront", "incapsula", "sucuri")

def extract_ip_and_port(ioc_value: str, ioc_type: str):
    if ioc_type == "ip:port":
        parts = ioc_value.split(":")
        return parts[0], int(parts[1]) if len(parts) > 1 and parts[1].isdigit() else None
    if ioc_type == "url":
        parsed = urlparse(ioc_value)
        host = parsed.hostname or ""
        ip_match = IPV4_REGEX.search(host)
        if ip_match:
            return ip_match.group(0), parsed.port
        try:
            return socket.gethostbyname(host), parsed.port
        except socket.gaierror:
            return None, None
    if ioc_type == "domain":
        try:
            return socket.gethostbyname(ioc_value.strip()), None
        except socket.gaierror:
            return None, None
    return None, None

def fetch_geoip_batch(ips: list) -> dict:
    if not ips:
        return {}
    resp = requests.post(
        GEOIP_BATCH_URL,
        json=ips[:100],
        params={"fields": "status,query,country,countryCode,city,isp,lat,lon"},
        timeout=20,
    )
    resp.raise_for_status()
    return {item["query"]: item for item in resp.json() if item.get("status") == "success"}

def normalize_timestamp(ts: str) -> str:
    # ממיר "2026-12-16 07:50:16 UTC" לפורמט ISO-8601 תקני "2026-12-16T07:50:16Z"
    if not ts:
        return None
    return ts.replace(" UTC", "Z").replace(" ", "T")

def run_producer(max_events: int = 150):
    if not AUTH_KEY:
        raise ValueError("Missing ABUSECH_AUTH_KEY in .env file!")

    producer = Producer({"bootstrap.servers": KAFKA_BOOTSTRAP})

    headers = {"Auth-Key": AUTH_KEY, "Content-Type": "application/json"}
    resp = requests.post(THREATFOX_URL, headers=headers, json={"query": "get_iocs", "days": 1}, timeout=30)
    resp.raise_for_status()
    raw_iocs = resp.json().get("data", [])
    print(f"Fetched {len(raw_iocs)} raw IOCs from ThreatFox.")

    network_types = {"ip:port", "url", "domain"}
    parsed_items = []
    for item in raw_iocs:
        if item.get("ioc_type") not in network_types:
            continue
        ip, port = extract_ip_and_port(item.get("ioc", ""), item.get("ioc_type"))
        if ip:
            parsed_items.append((item, ip, port))
        if len(parsed_items) >= max_events:
            break

    unique_ips = list({ip for _, ip, _ in parsed_items})
    print(f"Resolving GeoIP for {min(len(unique_ips), 100)} unique IPs...")
    geo_lookup = fetch_geoip_batch(unique_ips)

    sent = 0
    for item, ip, port in parsed_items:
        geo = geo_lookup.get(ip)
        if not geo:
            continue

        isp = geo.get("isp") or ""
        confidence = item.get("confidence_level", 0)
        event = {
            "ioc_id": str(item.get("id")),
            "timestamp": normalize_timestamp(item.get("first_seen")),
            "ioc_type": item.get("ioc_type"),
            "raw_ioc": item.get("ioc"),
            "attacker_ip": ip,
            "target_port": port,
            "threat_type": item.get("threat_type"),
            "malware_family": item.get("malware_printable"),
            "confidence_level": confidence,
            "severity": "HIGH" if confidence >= 85 else "MEDIUM",
            "is_cdn_proxy": any(cdn in isp.lower() for cdn in CDN_KEYWORDS),
            "country": geo.get("country"),
            "country_code": geo.get("countryCode"),
            "city": geo.get("city"),
            "isp": isp,
            "location": {"lat": float(geo["lat"]), "lon": float(geo["lon"])},
        }

        producer.produce(
            topic=TOPIC,
            key=ip.encode("utf-8"),
            value=json.dumps(event, ensure_ascii=False).encode("utf-8"),
        )
        sent += 1

    producer.flush()
    print(f"[OK] Produced {sent} events to Kafka topic '{TOPIC}'.")

if __name__ == "__main__":
    run_producer()