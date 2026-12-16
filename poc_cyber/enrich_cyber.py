import json
import os
import re
import socket
from urllib.parse import urlparse
import requests
from dotenv import load_dotenv

load_dotenv()

THREATFOX_URL = "https://threatfox-api.abuse.ch/api/v1/"
GEOIP_BATCH_URL = "http://ip-api.com/batch"
AUTH_KEY = os.getenv("ABUSECH_AUTH_KEY")

IPV4_REGEX = re.compile(r"\b(?:\d{1,3}\.){3}\d{1,3}\b")

def extract_ip_and_port(ioc_value: str, ioc_type: str):
    """חילוץ IP ופורט מתוך ip:port, URL או Domain"""
    if ioc_type == "ip:port":
        parts = ioc_value.split(":")
        return parts[0], int(parts[1]) if len(parts) > 1 and parts[1].isdigit() else None

    if ioc_type == "url":
        parsed = urlparse(ioc_value)
        host = parsed.hostname or ""
        ip_match = IPV4_REGEX.search(host)
        if ip_match:
            return ip_match.group(0), parsed.port
        # אם ה-URL מכיל שם דומיין במקום IP, ננסה לתרגם ל-IP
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
    """העשרה גיאוגרפית מרוכזת לעד 100 כתובות IP בקריאה אחת"""
    if not ips:
        return {}
    resp = requests.post(
        GEOIP_BATCH_URL,
        json=ips[:100],
        params={"fields": "status,query,country,countryCode,city,isp,lat,lon"},
        timeout=20,
    )
    resp.raise_for_status()
    geo_map = {}
    for item in resp.json():
        if item.get("status") == "success":
            geo_map[item["query"]] = item
    return geo_map

def run_enrichment():
    headers = {"Auth-Key": AUTH_KEY, "Content-Type": "application/json"}
    resp = requests.post(THREATFOX_URL, headers=headers, json={"query": "get_iocs", "days": 1}, timeout=30)
    raw_iocs = resp.json().get("data", [])
    print(f"Fetched {len(raw_iocs)} raw IOCs from ThreatFox.")

    # שלב 1: סינון וחילוץ כתובות IP מתוך אינדיקטורים רשתיים (ניקח 60 ראשונים לצורך POC מהיר)
    network_types = {"ip:port", "url", "domain"}
    parsed_items = []
    for item in raw_iocs:
        if item.get("ioc_type") not in network_types:
            continue
        ip, port = extract_ip_and_port(item.get("ioc", ""), item.get("ioc_type"))
        if ip:
            parsed_items.append((item, ip, port))
        if len(parsed_items) >= 60:
            break

    # שלב 2: העשרת GeoIP לכל כתובות ה-IP הייחודיות
    unique_ips = list({ip for _, ip, _ in parsed_items})
    print(f"Resolving GeoIP for {len(unique_ips)} unique malicious IPs...")
    geo_lookup = fetch_geoip_batch(unique_ips)

    # שלב 3: בניית רשומות מועשרות ואחידות
    enriched_threats = []
    for item, ip, port in parsed_items:
        geo = geo_lookup.get(ip)
        if not geo:
            continue

        confidence = item.get("confidence_level", 0)
        enriched_threats.append({
            "ioc_id": item.get("id"),
            "timestamp": item.get("first_seen"),
            "ioc_type": item.get("ioc_type"),
            "raw_ioc": item.get("ioc"),
            "attacker_ip": ip,
            "target_port": port,
            "threat_type": item.get("threat_type"),
            "malware_family": item.get("malware_printable"),
            "confidence_level": confidence,
            "severity": "HIGH" if confidence >= 85 else "MEDIUM",
            "country": geo.get("country"),
            "country_code": geo.get("countryCode"),
            "city": geo.get("city"),
            "isp": geo.get("isp"),
            # מבנה geo_point זהה למסלול התחבורה
            "location": {
                "lat": float(geo["lat"]),
                "lon": float(geo["lon"]),
            },
        })

    with open("poc_cyber/enriched_cyber.json", "w", encoding="utf-8") as f:
        json.dump(enriched_threats, f, indent=2, ensure_ascii=False)

    print(f"Enriched {len(enriched_threats)} cyber threat records -> saved to poc_cyber/enriched_cyber.json\n")
    if enriched_threats:
        print("=== Sample Enriched Cyber Record ===")
        print(json.dumps(enriched_threats[0], indent=2, ensure_ascii=False))

if __name__ == "__main__":
    run_enrichment()