import json
import os
from collections import Counter
import requests
from dotenv import load_dotenv

load_dotenv()

THREATFOX_URL = "https://threatfox-api.abuse.ch/api/v1/"
AUTH_KEY = os.getenv("ABUSECH_AUTH_KEY")

def fetch_recent_iocs(days: int = 1):
    if not AUTH_KEY:
        raise ValueError("Missing ABUSECH_AUTH_KEY in .env file!")

    headers = {
        "Auth-Key": AUTH_KEY,
        "Content-Type": "application/json",
    }
    payload = {
        "query": "get_iocs",
        "days": days,
    }

    print(f"Fetching ThreatFox IOCs from the last {days} day(s)...")
    response = requests.post(THREATFOX_URL, headers=headers, json=payload, timeout=30)
    response.raise_for_status()
    result = response.json()

    if result.get("query_status") != "ok":
        print("API returned status:", result.get("query_status"))
        return

    iocs = result.get("data", [])
    print(f"Total IOCs received: {len(iocs)}")

    # התפלגות לפי סוג אינדיקטור (ip:port, domain, url וכו')
    type_counts = Counter(item.get("ioc_type") for item in iocs)
    print("Breakdown by ioc_type:", dict(type_counts), "\n")

    if iocs:
        print("=== Sample IOC Record #1 ===")
        print(json.dumps(iocs[0], indent=2, ensure_ascii=False))
        with open("poc_cyber/sample_cyber.json", "w", encoding="utf-8") as f:
            json.dump(iocs[:50], f, indent=2, ensure_ascii=False)
        print("\nSaved first 50 IOCs to poc_cyber/sample_cyber.json")

if __name__ == "__main__":
    fetch_recent_iocs(days=1)