# NOTES — design decisions and findings

Why the pipeline is built the way it is. Each point is something we should be able to
explain at the project defense.

## 1. Delivery guarantees

- **Elasticsearch sink is at-least-once.** `enable.auto.commit` is off; offsets are
  committed only after the Bulk request succeeded. With auto-commit, Kafka could mark a
  message as read before it reached Elasticsearch, and a failed write would lose it
  silently (at-most-once).
- **Replays do not create duplicates** because every document has a deterministic `_id`
  (`vehicle_id + timestamp` for buses, `ioc_id` for threats). Re-indexing the same event
  overwrites it. That is why `docs.count` can be lower than the number of messages sent.
- **Retry vs. dead-letter.** Transport errors, HTTP 429 and 5xx are transient: retried
  with exponential backoff. If Elasticsearch stays down, the consumer stops *without
  committing*, so nothing is lost. Per-document errors such as a mapping conflict are
  permanent: retrying would loop forever, so the document goes to `pipeline.dlq` with the
  reason, and the stream continues.
- **Producers** use `enable.idempotence=true` + `acks=all`: broker-side retries cannot
  duplicate or drop an acknowledged message. Delivery callbacks count what the broker
  really acknowledged, instead of assuming `produce()` succeeded.

## 2. Landing zone (input of the batch layer)

- A **separate consumer group** (`poc-landing-sink`) writes raw messages to
  `data/landing/topic=<t>/dt=<date>/hour=<hour>/part-p<partition>-o<first>-o<last>.ndjson`.
  Separate group = independent offsets: an Elasticsearch outage does not stop the raw
  history from being stored, and vice versa.
- **Raw bytes, no parsing.** Even a malformed message is kept, so the batch layer can
  decide what to do with it. Cleaning and de-duplication belong to Silver.
- **Atomic write, then commit:** write `*.tmp` → `fsync` → `os.replace` → commit offsets.
  A crash between write and commit re-reads the batch. The file name is the offset range,
  and a Kafka log is immutable, so a replay produces the *same file with the same content*
  and overwrites it instead of creating a duplicate file.
- **`dt` / `hour` = processing time (UTC), not event time.** A late event lands in the
  folder of the hour it arrived. Downstream layers must partition by the event's own
  `timestamp`, not by the folder.

## 3. Producers

- **Loop mode** (`--interval N`) turns the one-shot scripts into long-running services for
  Docker. A failing pull (API timeout) is logged and retried on the next tick instead of
  killing the container.
- **GTFS route lookups are batched** (`line_refs` accepts a comma-separated list, 50 lines
  per request) and **cached for the life of the process**. Before: one HTTP request per
  line (~300 sequential requests, with timeouts). After: ~6 requests on the first run and
  only new lines afterwards.
- **Operator names come from GTFS `agency_name`**; the hardcoded dictionary is a fallback.
  This fixed operators that previously showed up as `Operator_<id>`.
- OpenBus ingests SIRI data with a delay, so each pull reads a 15-minute window that ends
  5 minutes ago. Consecutive windows overlap; deterministic ids absorb the overlap.

## 4. Configuration and operations

- All hosts, topics and batch sizes come from environment variables / `.env`
  (`common/config.py`), so the same code runs on the host and in Docker.
- Defaults use `127.0.0.1`, not `localhost`: on Windows `localhost` may resolve to `::1`
  first, and another local process can be listening there.
- Kibana data views and both maps are created by `setup_kibana.py` (saved-objects import
  with fixed ids, `overwrite=true`), so dashboards are reproducible and versioned in git.
- Healthchecks on Kafka, Elasticsearch and Kibana; services start only when their
  dependencies are healthy, and `es-sink` waits for the one-shot `setup` to finish.

## 5. Data findings for the next stage (transit track)

OpenBus (Stride API) exposes both the **plan** (GTFS) and the **actual** service (SIRI),
which makes a real batch analysis possible, not just a live map:

| Question | Source |
| --- | --- |
| Was a planned ride actually driven? | `/rides_execution/list` — planned rides of a line with `actual_start_time` (`null` = missed ride). Requires `line_ref`. |
| How late was a bus at each stop? | planned: `/gtfs_ride_stops/list` (`arrival_time`); actual: `/siri_ride_stops/list` → `nearest_siri_vehicle_location_id` → that GPS point's `recorded_at_time` |
| Line / operator / stop dimensions | `/gtfs_routes/list` (incl. `agency_name`), `/gtfs_agencies/list`, `/gtfs_stops/list` |

This maps naturally onto the target architecture: streaming (GPS → Kafka → Elasticsearch
map) plus a daily batch (plan + actual → Bronze → Silver → Gold star schema:
`dim_line`, `dim_operator`, `dim_stop`, `dim_date`, `fact_ride`, `fact_stop_arrival`).

## 6. Known limitations

- Each pull is capped (`BUS_LIMIT`, default 500 in Docker) and the API returns the
  *first* N pings of the window, so the live map is a sample, not every bus.
- `traffic_status` is derived from instantaneous speed only; a bus standing at a stop
  is `STOPPED`, not necessarily congested.
- Cyber track: the GeoIP location is that of the IP, often a proxy/CDN, not the attacker.
