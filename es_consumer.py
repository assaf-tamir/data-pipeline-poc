import json
import time
import requests
from confluent_kafka import Consumer

KAFKA_BOOTSTRAP = "127.0.0.1:9092"
ES_URL = "http://127.0.0.1:9200"

TOPIC_TO_INDEX = {
    "transit.buses": "poc-transit-buses",
    "cyber.threats": "poc-cyber-threats",
}

BATCH_SIZE = 50
FLUSH_INTERVAL_SEC = 2.0


def build_doc_id(topic: str, payload: dict) -> str:
    if topic == "transit.buses":
        raw_id = f"{payload.get('vehicle_id')}_{payload.get('timestamp')}"
        return raw_id.replace(":", "-").replace("+", "_")
    return str(payload.get("ioc_id"))


def flush_bulk(session: requests.Session, buffer: list, counts: dict):
    if not buffer:
        return

    lines = []
    for topic, index_name, doc_id, payload in buffer:
        lines.append(json.dumps({"index": {"_index": index_name, "_id": doc_id}}))
        lines.append(json.dumps(payload, ensure_ascii=False))
        counts[topic] += 1

    body = "\n".join(lines) + "\n"
    resp = session.post(
        f"{ES_URL}/_bulk?refresh=true",
        data=body.encode("utf-8"),
        headers={"Content-Type": "application/x-ndjson"},
        timeout=15,
    )
    resp.raise_for_status()
    result = resp.json()

    if result.get("errors"):
        for item in result.get("items", []):
            err = item.get("index", {}).get("error")
            if err:
                print(f"[ES Bulk Error] {err}")
                break

    print(
        f"[FLUSH] Sent {len(buffer)} docs | Total processed -> "
        f"Buses: {counts['transit.buses']} | Cyber: {counts['cyber.threats']}"
    )
    buffer.clear()


def run_consumer():
    consumer = Consumer({
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "group.id": "poc-es-sink-v2",
        "auto.offset.reset": "earliest",
    })
    consumer.subscribe(list(TOPIC_TO_INDEX.keys()))
    session = requests.Session()

    print(f"Listening to Kafka topics: {list(TOPIC_TO_INDEX.keys())} (Press Ctrl+C to stop)...")

    counts = {"transit.buses": 0, "cyber.threats": 0}
    buffer = []
    last_flush = time.time()

    try:
        while True:
            msg = consumer.poll(timeout=0.5)
            if msg is not None:
                if msg.error():
                    print(f"[Kafka Error] {msg.error()}")
                else:
                    topic = msg.topic()
                    index_name = TOPIC_TO_INDEX[topic]
                    payload = json.loads(msg.value().decode("utf-8"))
                    doc_id = build_doc_id(topic, payload)
                    buffer.append((topic, index_name, doc_id, payload))

            if len(buffer) >= BATCH_SIZE or (buffer and time.time() - last_flush >= FLUSH_INTERVAL_SEC):
                flush_bulk(session, buffer, counts)
                last_flush = time.time()
    except KeyboardInterrupt:
        flush_bulk(session, buffer, counts)
        print(f"\nStopped. Final processed -> Buses: {counts['transit.buses']} | Cyber: {counts['cyber.threats']}")
    finally:
        session.close()
        consumer.close()


if __name__ == "__main__":
    run_consumer()