"""Spark Structured Streaming: Kafka `transit.buses` -> 5-minute line windows -> Elasticsearch.

For every line and 5-minute event-time window: number of GPS pings, average speed, share
of stopped pings and the mean position. Results go to the `poc-transit-line-speed` index
for live Kibana views ("which lines are slow right now").

- Event time + watermark: OpenBus delivers pings 5-20 minutes late and pulls overlap, so a
  window stays open for 20 minutes of event time before Spark finalises and drops it.
- Output mode `update` + a deterministic document id (`line_ref` + window start): every
  micro-batch re-sends the windows that changed and Elasticsearch overwrites them.
- The checkpoint stores Kafka offsets and window state, so a restart resumes exactly where
  it stopped instead of re-reading the topic.

The raw per-event index (`poc-transit-buses`) stays with the lightweight Python sink
(`es_consumer.py`), which handles per-document errors and the DLQ; Spark is used where it
adds value - stateful, windowed aggregation.
"""

from __future__ import annotations

import json
import logging
import os

import requests
from pyspark.sql import DataFrame

from spark_jobs import transforms as tf
from spark_jobs.session import build_session, env

log = logging.getLogger("streaming_line_speed")

ES_URL = env("ES_URL", "http://elasticsearch:9200")
INDEX = env("LINE_SPEED_INDEX", "poc-transit-line-speed")


def to_es_docs(rows: list[dict]) -> list[tuple[str, dict]]:
    docs = []
    for r in rows:
        start = r["w"]["start"].isoformat() + "Z"
        doc = {
            "timestamp": start,
            "window_end": r["w"]["end"].isoformat() + "Z",
            "line_ref": r["line_ref"],
            "line_number": r["line_number"],
            "operator_name": r["operator_name"],
            "pings": r["pings"],
            "avg_speed_kmh": r["avg_speed_kmh"],
            "stopped_pct": r["stopped_pct"],
        }
        if r["lat"] is not None and r["lon"] is not None:
            doc["location"] = {"lat": r["lat"], "lon": r["lon"]}
        docs.append((f"{r['line_ref']}_{start}", doc))
    return docs


def write_batch(batch_df: DataFrame, batch_id: int) -> None:
    # A micro-batch of windows is small (lines x open windows), so collecting to the driver
    # and one Bulk request is simpler and safer than a connector jar per ES version.
    rows = [row.asDict(recursive=True) for row in batch_df.collect()]
    if not rows:
        return
    lines = []
    for doc_id, doc in to_es_docs(rows):
        lines.append(json.dumps({"index": {"_index": INDEX, "_id": doc_id}}))
        lines.append(json.dumps(doc, ensure_ascii=False))
    resp = requests.post(
        f"{ES_URL}/_bulk",
        data=("\n".join(lines) + "\n").encode("utf-8"),
        headers={"Content-Type": "application/x-ndjson"},
        timeout=30,
    )
    resp.raise_for_status()
    if resp.json().get("errors"):
        # Raising fails the micro-batch; Spark retries it from the checkpoint.
        raise RuntimeError(f"Bulk errors in batch {batch_id}: {resp.text[:500]}")
    log.info("Batch %d: upserted %d line windows", batch_id, len(rows))


def main() -> None:
    logging.basicConfig(
        level=os.environ.get("LOG_LEVEL", "INFO"),
        format="%(asctime)s %(levelname)-7s %(name)s | %(message)s",
    )
    logging.getLogger("py4j").setLevel(logging.WARNING)  # one INFO line per callback otherwise
    spark = build_session("transit-line-speed-stream")
    spark.sparkContext.setLogLevel("WARN")

    kafka = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", env("KAFKA_BOOTSTRAP", "kafka:29092"))
        .option("subscribe", env("TRANSIT_TOPIC", "transit.buses"))
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", env("STREAM_MAX_OFFSETS", "5000"))
        .option("failOnDataLoss", "false")
        .load()
    )
    windows = tf.line_speed_windows(tf.parse_bus_events(kafka).withWatermark("ts", "20 minutes"))
    query = (
        windows.writeStream.outputMode("update")
        .foreachBatch(write_batch)
        .option("checkpointLocation", env("CHECKPOINT_DIR", "/opt/spark/checkpoints/line_speed"))
        .trigger(processingTime=env("STREAM_TRIGGER", "30 seconds"))
        .start()
    )
    log.info("Streaming %s -> %s/%s", env("TRANSIT_TOPIC", "transit.buses"), ES_URL, INDEX)
    query.awaitTermination()


if __name__ == "__main__":
    main()
