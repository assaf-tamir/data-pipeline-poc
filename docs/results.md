# Results: one week of plan vs. actual (2026-12-13 → 2026-12-20)

A backfill of 8 service days with the `transit_daily_batch` DAG. Every run passed all 8 data
quality checks. The numbers below are the ones the dashboard shows: they were read with the
dashboard's own data functions as `analyst_ro`. The final presentation, the offline demo backup
and these numbers all come from the same run.

**Scope.** The same 60 lines on every day (`BATCH_LINE_REFS`, see [Reproduce](#reproduce)):
- line 143 in both directions (Superbus, Holon ↔ Petah Tikva), the line used in the demo;
- the 58 busiest lines by GPS pings on 2026-12-16.

On Friday and Saturday only 57 and 53 of these lines run. Stop-level delays cover the first 10
lines of the set.

## Daily summary

| Date | Day | Lines | Planned | Executed | Missed | Missed % | Duration Δ (min) | Stop coverage % | Stop delay (min) | On time % |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 2026-12-13 | Sun | 60 | 4,303 | 4,181 | 122 | 2.84 | +14.6 | 26.9 | +8.2 | 36.0 |
| 2026-12-14 | Mon | 60 | 4,312 | 4,189 | 123 | 2.85 | +15.9 | 18.1 | +9.2 | 39.5 |
| 2026-12-15 | Tue | 60 | 4,307 | 4,182 | 125 | 2.90 | +16.3 | 38.7 | +11.9 | 33.8 |
| 2026-12-16 | Wed | 60 | 4,307 | 4,215 | 92 | 2.14 | +16.0 | **6.7** | *(excluded)* | — |
| 2026-12-17 | Thu | 60 | 4,293 | 4,105 | 188 | 4.38 | +15.8 | 30.2 | +9.2 | 37.6 |
| 2026-12-18 | Fri | 57 | 1,872 | 1,865 | 7 | 0.37 | +13.4 | 26.7 | +11.2 | 30.6 |
| 2026-12-19 | Sat | 53 | 797 | 790 | 7 | 0.88 | +6.3 | 36.2 | +8.2 | 41.0 |
| 2026-12-20 | Sun | 60 | 4,146 | 4,053 | 93 | 2.24 | +15.0 | 27.3 | +9.2 | 36.2 |

* **Duration Δ** is the actual minus planned ride duration, averaged with a weight per executed ride.
* **Stop delay** is the actual minus planned arrival at the stop, weighted by valid observations.
* **On time** means between −2 and +5 minutes of the planned arrival.
* **Stop coverage** is the share of planned stops for which OpenBus has a GPS point within 200 m.
* A day whose coverage is below half of the median day is left out of the stop averages: here 2026-12-16, at 6.7%.

## Weekdays vs. weekend

| | Days | Planned rides / day | Missed % | Duration Δ (min) | Stop delay (min) |
|---|---:|---:|---:|---:|---:|
| Weekdays (Sun–Thu) | 6 | 4,278 | 2.89 | +15.6 | +9.8 |
| Weekend (Fri–Sat) | 2 | 1,334 | 0.52 | +11.3 | +10.1 |

Both rows are weighted by volume, not averaged day by day.

## Findings

- **757 of 28,337 planned rides (2.67%) have no matching actual ride.** On weekdays this is 2.89%. Thursday 2026-12-17 was the worst day at 4.38%. Weekends carry about a third of the weekday volume and have almost no missed rides (0.52%).
- **Weekday rides take about 16 minutes longer than planned.** On Saturday, when traffic is light, the gap is about 6 minutes.
- **Buses reach a stop 9.8 minutes late on average.** Only 31–41% of stop arrivals are on time.
- **Line 143 on 2026-12-15 is far worse than the average.** Its stops average 18.4 minutes of delay (P90: 33.8 minutes), and only 18% of its arrivals are on time.
- **Operators with the most missed rides** (only operators with more than 500 planned rides): Superbus 9.9% and United Tours 9.5%. Metropoline follows at 4.8%, while Dan and Electra Afikim are at 2.6–2.7%.

## Screenshots

Multi-day trends. 2026-12-16 is left out of the stop-delay line because of its low coverage:

![Trends tab](images/results/trends.png)

Stop-level delays of line 143 on 2026-12-15:

![Stop delays tab](images/results/stops.png)

Operators and worst lines for 2026-12-20:

![Operators tab](images/results/ops.png)

## Data caveats

- **Stop coverage is partial at the source.** OpenBus Stride fills the nearest GPS point for only part of the SIRI stops: 6.7% to 38.7% of planned stops per day here. Coverage is therefore judged against the median day (`STOP_COVERAGE_MIN_RATIO`), not against a fixed floor.
- **The latest day is still being filled.** In the 07:00 run on 2026-12-21, the stop delay for 2026-12-20 came out at −1.7 min. Re-run later that day, the same day gave about +9 min. Re-run the last day after 1–2 days.
- **Missed does not mean cancelled.** A planned ride without a matching SIRI ride can also be a reporting or matching gap.
- **The sample has a single weekend.**

## Reproduce

Add the fixed line set to `.env`. Line 143 comes first, so that it falls inside the stop-level subset (`BATCH_STOP_MAX_LINES=10`):

```bash
BATCH_LINE_REFS=43392,43393,17905,18216,17007,17011,1157,17546,1182,1159,17510,1086,9807,17006,9809,17511,9808,17545,9493,18079,17827,18223,1104,37792,17514,17826,17515,42802,1107,38330,9867,18217,1128,1110,17516,17421,1105,17016,37794,9854,17004,42027,17517,9853,18118,42803,23378,42804,17786,37173,1095,17423,9855,17518,17685,17499,17500,1091,1027,17531
```

Then trigger `transit_daily_batch` once per day, with `{"service_date": "2026-12-13"}` through `"2026-12-20"`, and open the dashboard:

```bash
docker compose --profile batch up -d
docker compose --profile dashboard up -d dashboard   # http://localhost:8501
```

Plan and actual data come from the public OpenBus Stride API, so the ride-level numbers come
out the same on any machine. Stop coverage can come out a little higher, because OpenBus keeps
filling it in after the fact.
