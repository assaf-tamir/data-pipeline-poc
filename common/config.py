"""Runtime settings shared by producers, the consumer and setup scripts.

Every value can be overridden by an environment variable or by the `.env` file in the
project root, so the same code runs on the host and inside Docker without edits.
"""

from __future__ import annotations

import os

from dotenv import load_dotenv

load_dotenv()

# 127.0.0.1 rather than localhost: on Windows "localhost" may resolve to ::1 first,
# which Kafka and Elasticsearch in Docker do not listen on.
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "127.0.0.1:9092")
ES_URL = os.getenv("ES_URL", "http://127.0.0.1:9200")
KIBANA_URL = os.getenv("KIBANA_URL", "http://127.0.0.1:5601")

TRANSIT_TOPIC = os.getenv("TRANSIT_TOPIC", "transit.buses")
CYBER_TOPIC = os.getenv("CYBER_TOPIC", "cyber.threats")
# Messages the sink could not index (bad JSON, missing id, mapping errors) go here
# instead of stopping the consumer or being silently dropped.
DLQ_TOPIC = os.getenv("DLQ_TOPIC", "pipeline.dlq")

TRANSIT_INDEX = os.getenv("TRANSIT_INDEX", "poc-transit-buses")
CYBER_INDEX = os.getenv("CYBER_INDEX", "poc-cyber-threats")
# 5-minute line aggregates written by the Spark Structured Streaming job
LINE_SPEED_INDEX = os.getenv("LINE_SPEED_INDEX", "poc-transit-line-speed")

CONSUMER_GROUP = os.getenv("CONSUMER_GROUP", "poc-es-sink-v2")
BATCH_SIZE = int(os.getenv("BATCH_SIZE", "50"))
FLUSH_INTERVAL_SEC = float(os.getenv("FLUSH_INTERVAL_SEC", "2.0"))

ABUSECH_AUTH_KEY = os.getenv("ABUSECH_AUTH_KEY")

LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO")
# Ship logs to Elasticsearch as well (enabled in docker-compose for pipeline services).
LOG_TO_ES = os.getenv("LOG_TO_ES", "false").lower() == "true"
LOG_INDEX = os.getenv("LOG_INDEX", "pipeline-logs")
SERVICE_NAME = os.getenv("SERVICE_NAME", "local")

# ---------------------------------------------------------------- batch layer
# Raw zone (MongoDB) and warehouse (Postgres). Defaults match docker-compose for local dev.
MONGO_URI = os.getenv("MONGO_URI", "mongodb://etl:etl_dev_password@127.0.0.1:27018/transit_raw")
MONGO_RAW_DB = os.getenv("MONGO_RAW_DB", "transit_raw")

DWH_HOST = os.getenv("DWH_HOST", "127.0.0.1")
DWH_PORT = int(os.getenv("DWH_PORT", "5434"))
DWH_DB = os.getenv("DWH_DB", "transit_dwh")
DWH_USER = os.getenv("DWH_USER", "etl_writer")
DWH_PASSWORD = os.getenv("DWH_PASSWORD", "etl_dev_password")

LANDING_DIR = os.getenv("LANDING_DIR", "data/landing")
# How many of the busiest lines (by GPS pings on the day) the daily batch analyses.
BATCH_MAX_LINES = int(os.getenv("BATCH_MAX_LINES", "60"))

# Optional fixed line set, e.g. "10001,10002". Day-over-day trends are only comparable when
# every day covers the same lines; otherwise each day uses its own busiest lines.
BATCH_LINE_REFS = [int(x) for x in os.getenv("BATCH_LINE_REFS", "").split(",") if x.strip()]

# Subset of the analysed lines to extract stop-level arrival delays for (API volume control).
BATCH_STOP_MAX_LINES = int(os.getenv("BATCH_STOP_MAX_LINES", "10"))
