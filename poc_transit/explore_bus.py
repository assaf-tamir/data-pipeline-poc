import json
from datetime import datetime, timedelta, timezone
import requests

BASE_URL = "https://open-bus-stride-api.hasadna.org.il/siri_vehicle_locations/list"

def fetch_recent_buses(limit: int = 5):
    # define a time window for the last 5 minutes
    now_utc = datetime.now(timezone.utc)
    time_to = now_utc - timedelta(minutes=5)
    time_from = time_to - timedelta(minutes=15)
    
    params = {"recorded_at_time_from": time_from.isoformat(),
              "recorded_at_time_to": time_to.isoformat(),
              "limit": limit,
              }
    print(f"Fetching OpenBus GPS pings from {time_from.strftime('%H:%M:%S')} to {time_to.strftime('%H:%M:%S')} UTC...")
    response = requests.get(BASE_URL, params=params, timeout=30)
    response.raise_for_status()
    data = response.json()
    
    print(f"Records recieved: {len(data)}\n")
    if data:
        print("=== Sample Bus Record #1 ===")
        print(json.dumps(data[0], indent=2, ensure_ascii=False))
        #save sample
        with open("poc_transit/sample_bus.json", "w", encoding="utf-8") as f:
            json.dump(data,f, indent=2, ensure_ascii=False)
        print("\nSaved full sample to poc_transit/sample_bus.json")
    else:
        print("No buses returned in this 15-min window (try widening timedelta if running late at night).")

if __name__ == "__main__":
    fetch_recent_buses(limit=10)