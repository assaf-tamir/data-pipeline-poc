import json
from datetime import datetime, timedelta, timezone
import requests

SIRI_URL = "https://open-bus-stride-api.hasadna.org.il/siri_vehicle_locations/list"
GTFS_ROUTES_URL = "https://open-bus-stride-api.hasadna.org.il/gtfs_routes/list"

# מילון פענוח קודי מפעילים של משרד התחבורה
OPERATOR_NAMES = {
    3: "אגד",
    4: "אגד תעבורה",
    5: "דן",
    7: "נסיעות ותיירות",
    14: "נתיב אקספרס",
    15: "מטרופולין",
    16: "סופרבוס",
    18: "קווים",
    25: "אלקטרה אפיקים",
    31: "דן בדרום",
    32: "דן באר שבע",
}

def lookup_route_details(line_refs: set) -> dict:
    """שליפת מספר קו ומסלול מילולי מטבלת GTFS Routes לפי line_ref"""
    route_cache = {}
    for line_ref in line_refs:
        if not line_ref:
            continue
        try:
            resp = requests.get(
                GTFS_ROUTES_URL,
                params={"line_refs": line_ref, "order_by": "date desc", "limit": 1},
                timeout=10,
            )
            if resp.ok and resp.json():
                route = resp.json()[0]
                route_cache[line_ref] = {
                    "line_number": route.get("route_short_name", "Unknown"),
                    "route_name": route.get("route_long_name", "Unknown"),
                }
        except requests.RequestException:
            continue
    return route_cache

def classify_speed(velocity: int) -> str:
    if velocity is None or velocity == 0:
        return "STOPPED"
    if velocity < 15:
        return "CONGESTED"
    return "FLOWING"

def run_enrichment():
    now_utc = datetime.now(timezone.utc)
    time_to = now_utc - timedelta(minutes=5)
    time_from = time_to - timedelta(minutes=15)

    params = {
        "recorded_at_time_from": time_from.isoformat(),
        "recorded_at_time_to": time_to.isoformat(),
        "limit": 25,
    }
    raw_buses = requests.get(SIRI_URL, params=params, timeout=30).json()
    print(f"Fetched {len(raw_buses)} raw GPS records.")

    # איסוף מזהי קווים ייחודיים לביצוע Lookup יעיל פעם אחת לכל קו
    unique_line_refs = {b.get("siri_route__line_ref") for b in raw_buses if b.get("siri_route__line_ref")}
    route_lookup = lookup_route_details(unique_line_refs)

    enriched_records = []
    for bus in raw_buses:
        lat, lon = bus.get("lat"), bus.get("lon")
        if lat is None or lon is None:
            continue

        op_id = bus.get("siri_route__operator_ref")
        line_ref = bus.get("siri_route__line_ref")
        route_info = route_lookup.get(line_ref, {"line_number": str(line_ref), "route_name": "N/A"})

        enriched_records.append({
            "event_id": bus.get("id"),
            "timestamp": bus.get("recorded_at_time"),
            "operator_id": op_id,
            "operator_name": OPERATOR_NAMES.get(op_id, f"Operator_{op_id}"),
            "line_number": route_info["line_number"],
            "route_name": route_info["route_name"],
            "vehicle_id": bus.get("siri_ride__vehicle_ref"),
            "velocity_kmh": bus.get("velocity", 0),
            "traffic_status": classify_speed(bus.get("velocity")),
            # מבנה geo_point תקני עבור Elasticsearch ו-Kibana
            "location": {
                "lat": float(lat),
                "lon": float(lon),
            },
        })

    with open("poc_transit/enriched_bus.json", "w", encoding="utf-8") as f:
        json.dump(enriched_records, f, indent=2, ensure_ascii=False)

    print(f"Enriched {len(enriched_records)} bus records -> saved to poc_transit/enriched_bus.json\n")
    if enriched_records:
        print("=== Sample Enriched Bus Record ===")
        print(json.dumps(enriched_records[0], indent=2, ensure_ascii=False))

if __name__ == "__main__":
    run_enrichment()