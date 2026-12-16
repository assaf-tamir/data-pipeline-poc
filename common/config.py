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

CONSUMER_GROUP = os.getenv("CONSUMER_GROUP", "poc-es-sink-v2")
BATCH_SIZE = int(os.getenv("BATCH_SIZE", "50"))
FLUSH_INTERVAL_SEC = float(os.getenv("FLUSH_INTERVAL_SEC", "2.0"))

ABUSECH_AUTH_KEY = os.getenv("ABUSECH_AUTH_KEY")

LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO")
