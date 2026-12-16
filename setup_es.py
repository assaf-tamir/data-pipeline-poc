"""Creates the Elasticsearch indices with explicit mappings (`location` as geo_point).

Idempotent: an existing index is left untouched.
"""

from __future__ import annotations

import logging

from common import config
from common.infra import http_session, setup_logging

log = logging.getLogger("setup_es")

INDICES = {
    config.TRANSIT_INDEX: {
        "mappings": {
            "properties": {
                "event_id": {"type": "keyword"},
                "timestamp": {"type": "date"},
                "operator_id": {"type": "integer"},
                "operator_name": {"type": "keyword"},
                "line_number": {"type": "keyword"},
                "route_name": {"type": "text", "fields": {"keyword": {"type": "keyword"}}},
                "vehicle_id": {"type": "keyword"},
                "velocity_kmh": {"type": "integer"},
                "traffic_status": {"type": "keyword"},
                "location": {"type": "geo_point"},
            }
        }
    },
    config.CYBER_INDEX: {
        "mappings": {
            "properties": {
                "ioc_id": {"type": "keyword"},
                "timestamp": {"type": "date"},
                "ioc_type": {"type": "keyword"},
                "raw_ioc": {"type": "keyword"},
                "attacker_ip": {"type": "ip"},
                "target_port": {"type": "integer"},
                "threat_type": {"type": "keyword"},
                "malware_family": {"type": "keyword"},
                "confidence_level": {"type": "integer"},
                "severity": {"type": "keyword"},
                "is_cdn_proxy": {"type": "boolean"},
                "country": {"type": "keyword"},
                "country_code": {"type": "keyword"},
                "city": {"type": "keyword"},
                "isp": {"type": "keyword"},
                "location": {"type": "geo_point"},
            }
        }
    },
}


def create_indices() -> None:
    setup_logging()
    with http_session(retries=5) as session:
        for index_name, body in INDICES.items():
            if session.head(f"{config.ES_URL}/{index_name}", timeout=10).status_code == 200:
                log.info("[SKIP] Index '%s' already exists", index_name)
                continue
            resp = session.put(f"{config.ES_URL}/{index_name}", json=body, timeout=10)
            resp.raise_for_status()
            log.info("[OK] Created index '%s' with geo_point mapping", index_name)


if __name__ == "__main__":
    create_indices()
