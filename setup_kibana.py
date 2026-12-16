"""Creates the Kibana data views and the two maps as code, so a fresh install shows the
same dashboards as the screenshots without clicking through the UI.

Idempotent: objects have fixed ids and are imported with overwrite=true.
"""

from __future__ import annotations

import json
import logging
import time
from typing import Any

from common import config
from common.http import http_session
from common.infra import setup_logging

log = logging.getLogger("setup_kibana")

KIBANA_URL = config.KIBANA_URL
HEADERS = {"kbn-xsrf": "setup_kibana"}

TRANSIT_VIEW = config.TRANSIT_INDEX
CYBER_VIEW = config.CYBER_INDEX
LINE_SPEED_VIEW = config.LINE_SPEED_INDEX

BASEMAP = {
    "id": "basemap",
    "type": "EMS_VECTOR_TILE",
    "label": None,
    "sourceDescriptor": {"type": "EMS_TMS", "isAutoSelect": True, "lightModeDefault": "road_map"},
    "style": {"type": "EMS_VECTOR_TILE"},
    "visible": True,
    "alpha": 1,
    "minZoom": 0,
    "maxZoom": 24,
    "includeInFitToBounds": True,
}


def _categorical(field: str, palette: list[tuple[str | None, str]]) -> dict[str, Any]:
    return {
        "type": "DYNAMIC",
        "options": {
            "field": {"name": field, "origin": "source"},
            "type": "CATEGORICAL",
            "useCustomColorPalette": True,
            "customColorPalette": [{"stop": stop, "color": color} for stop, color in palette],
            "colorCategory": "palette_0",
        },
    }


def _documents_layer(
    layer_id: str, label: str, ref: str, tooltip: list[str], fill: dict[str, Any]
) -> dict[str, Any]:
    return {
        "id": layer_id,
        "type": "GEOJSON_VECTOR",
        "label": label,
        "sourceDescriptor": {
            "type": "ES_SEARCH",
            "id": f"{layer_id}-source",
            "geoField": "location",
            "scalingType": "LIMIT",
            "sortField": "timestamp",
            "sortOrder": "desc",
            "tooltipProperties": tooltip,
            "applyGlobalQuery": True,
            "applyGlobalTime": True,
            "indexPatternRefName": ref,
        },
        "style": {
            "type": "VECTOR",
            "properties": {
                "fillColor": fill,
                "lineColor": {"type": "STATIC", "options": {"color": "#FFFFFF"}},
                "lineWidth": {"type": "STATIC", "options": {"size": 1}},
                "iconSize": {"type": "STATIC", "options": {"size": 6}},
                "symbolizeAs": {"options": {"value": "circle"}},
            },
            "isTimeAware": True,
        },
        "visible": True,
        "alpha": 0.9,
        "minZoom": 0,
        "maxZoom": 24,
        "includeInFitToBounds": True,
    }


def _clusters_layer(layer_id: str, label: str, ref: str) -> dict[str, Any]:
    return {
        "id": layer_id,
        "type": "GEOJSON_VECTOR",
        "label": label,
        "sourceDescriptor": {
            "type": "ES_GEO_GRID",
            "id": f"{layer_id}-source",
            "geoField": "location",
            "requestType": "point",
            "resolution": "COARSE",
            "metrics": [{"type": "count"}],
            "applyGlobalQuery": True,
            "applyGlobalTime": True,
            "indexPatternRefName": ref,
        },
        "style": {
            "type": "VECTOR",
            "properties": {
                "fillColor": {"type": "STATIC", "options": {"color": "#E7664C"}},
                "lineColor": {"type": "STATIC", "options": {"color": "#FFFFFF"}},
                "lineWidth": {"type": "STATIC", "options": {"size": 1}},
                "iconSize": {
                    "type": "DYNAMIC",
                    "options": {
                        "field": {"name": "doc_count", "origin": "source"},
                        "minSize": 8,
                        "maxSize": 32,
                        "fieldMetaOptions": {"isEnabled": True, "sigma": 3},
                    },
                },
                "labelText": {
                    "type": "DYNAMIC",
                    "options": {"field": {"name": "doc_count", "origin": "source"}},
                },
                "symbolizeAs": {"options": {"value": "circle"}},
            },
            "isTimeAware": True,
        },
        "visible": True,
        "alpha": 0.6,
        "minZoom": 0,
        "maxZoom": 24,
        "includeInFitToBounds": True,
    }


def _map(
    map_id: str, title: str, center: tuple[float, float], zoom: float, layers: list[dict]
) -> dict[str, Any]:
    refs = [
        {
            "name": layer["sourceDescriptor"]["indexPatternRefName"],
            "type": "index-pattern",
            "id": layer.pop("_view"),
        }
        for layer in layers
        if "_view" in layer
    ]
    map_state = {
        "zoom": zoom,
        "center": {"lon": center[0], "lat": center[1]},
        "timeFilters": {"from": "now-24h", "to": "now"},
        "refreshConfig": {"isPaused": False, "interval": 30000},
        "query": {"query": "", "language": "kuery"},
        "filters": [],
        "settings": {"autoFitToDataBounds": False},
    }
    return {
        "type": "map",
        "id": map_id,
        "attributes": {
            "title": title,
            "description": "Created by setup_kibana.py",
            "layerListJSON": json.dumps([BASEMAP, *layers]),
            "mapStateJSON": json.dumps(map_state),
            "uiStateJSON": json.dumps({"isLayerTOCOpen": True, "openTOCDetails": []}),
        },
        "references": refs,
    }


def _with_view(layer: dict[str, Any], view_id: str) -> dict[str, Any]:
    return {**layer, "_view": view_id}


def saved_objects() -> list[dict[str, Any]]:
    log_view = {
        "type": "index-pattern",
        "id": config.LOG_INDEX,
        "attributes": {"title": config.LOG_INDEX, "name": "Pipeline logs",
                       "timeFieldName": "@timestamp"},
    }  # fmt: skip
    views = [log_view, *[
        {"type": "index-pattern", "id": view, "attributes": {"title": view, "name": view,
                                                             "timeFieldName": "timestamp"}}
        for view in (TRANSIT_VIEW, CYBER_VIEW, LINE_SPEED_VIEW)
    ]]  # fmt: skip
    buses = _documents_layer(
        "buses", "Buses (by traffic status)", "layer_1_source_index_pattern",
        ["line_number", "route_name", "operator_name", "velocity_kmh", "traffic_status"],
        _categorical("traffic_status", [(None, "#999999"), ("FLOWING", "#54B399"),
                                        ("CONGESTED", "#D6BF57"), ("STOPPED", "#E7664C")]),
    )  # fmt: skip
    threats = _documents_layer(
        "threats", "IOCs (by severity)", "layer_1_source_index_pattern",
        ["malware_family", "threat_type", "attacker_ip", "isp", "country", "severity"],
        _categorical("severity", [(None, "#999999"), ("HIGH", "#E7664C"), ("MEDIUM", "#D6BF57")]),
    )  # fmt: skip
    clusters = _clusters_layer("threat-clusters", "IOC clusters", "layer_2_source_index_pattern")
    return [
        *views,
        _map("israel-live-buses", "Israel Live Buses Map", (34.9, 31.8), 7,
             [_with_view(buses, TRANSIT_VIEW)]),
        _map("global-cyber-radar", "POC - Global Cyber Radar", (15.0, 30.0), 1.5,
             [_with_view(threats, CYBER_VIEW), _with_view(clusters, CYBER_VIEW)]),
    ]  # fmt: skip


def wait_for_kibana(session: Any, timeout_sec: float = 180) -> None:
    deadline = time.monotonic() + timeout_sec
    while time.monotonic() < deadline:
        try:
            resp = session.get(f"{KIBANA_URL}/api/status", timeout=5)
            if resp.ok and resp.json()["status"]["overall"]["level"] == "available":
                return
        except Exception:  # Kibana is still starting: connection refused / 503 / partial JSON
            pass
        log.info("Waiting for Kibana at %s ...", KIBANA_URL)
        time.sleep(5)
    raise SystemExit(f"Kibana not available at {KIBANA_URL} after {timeout_sec}s")


def main() -> None:
    setup_logging()
    session = http_session(retries=2)
    wait_for_kibana(session)

    ndjson = "\n".join(json.dumps(obj) for obj in saved_objects()) + "\n"
    resp = session.post(
        f"{KIBANA_URL}/api/saved_objects/_import",
        params={"overwrite": "true"},
        headers=HEADERS,
        files={"file": ("objects.ndjson", ndjson.encode("utf-8"), "application/ndjson")},
        timeout=30,
    )
    resp.raise_for_status()
    result = resp.json()
    if not result.get("success"):
        raise SystemExit(f"Kibana import failed: {json.dumps(result.get('errors'))[:1000]}")
    log.info("[OK] Imported %d Kibana objects (4 data views + 2 maps)", result["successCount"])
    log.info("Open %s/app/maps", KIBANA_URL)


if __name__ == "__main__":
    main()
