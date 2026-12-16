"""Bonus 9 - performance: query plans with and without the indexes, written to
docs/performance.md.

Postgres: each query runs under EXPLAIN ANALYZE as is, then again inside a transaction
that drops the index first and is rolled back - so the comparison is on the same data and
the warehouse is never left without its index.
MongoDB: the same filter with the service_date index (normal plan) and with a forced
collection scan (`hint({$natural: 1})`).

    python -m scripts.perf_report --date 2026-12-15   (needs `--profile batch` running)
"""

from __future__ import annotations

import argparse
import re
from datetime import date
from pathlib import Path

import psycopg2
from pymongo import MongoClient

from batch.quality import date_key
from common import config

OUT = Path("docs/performance.md")

PG_CASES = [
    (
        "Missed rides of one line on one day",
        "ix_fact_ride_date_line",
        """SELECT gtfs_ride_id, planned_start FROM dwh.fact_ride
WHERE date_key = %(dk)s AND line_key = %(line)s AND NOT is_executed""",
    ),
    (
        "All missed rides of a day (partial index)",
        "ix_fact_ride_missed",
        """SELECT line_key, count(*) FROM dwh.fact_ride
WHERE date_key = %(dk)s AND NOT is_executed GROUP BY line_key""",
    ),
    (
        "One operator's rides over a date range",
        "ix_fact_ride_operator",
        """SELECT date_key, count(*), avg(duration_delta_min) FROM dwh.fact_ride
WHERE operator_key = %(op)s AND date_key BETWEEN %(dk)s - 7 AND %(dk)s GROUP BY date_key""",
    ),
]


def explain(cur, sql: str, params: dict) -> str:  # type: ignore[no-untyped-def]
    cur.execute("EXPLAIN (ANALYZE, BUFFERS, COSTS OFF, TIMING ON) " + sql, params)
    return "\n".join(row[0] for row in cur.fetchall())


def exec_ms(plan: str) -> str:
    m = re.search(r"Execution Time: ([\d.]+) ms", plan)
    return m.group(1) if m else "?"


def top_node(plan: str) -> str:
    for line in plan.splitlines():
        stripped = line.strip().lstrip("->").strip()
        if "Scan" in stripped:
            return stripped.split("  ")[0]
    return plan.splitlines()[0]


def postgres_section(day: date) -> list[str]:
    conn = psycopg2.connect(
        host=config.DWH_HOST, port=config.DWH_PORT, dbname=config.DWH_DB,
        user=config.DWH_USER, password=config.DWH_PASSWORD,
    )  # fmt: skip
    out = ["## PostgreSQL (warehouse)", ""]
    with conn, conn.cursor() as cur:
        cur.execute("SELECT count(*) FROM dwh.fact_ride")
        rows = cur.fetchone()[0]
        cur.execute(
            "SELECT line_key, operator_key FROM dwh.fact_ride WHERE date_key = %s "
            "GROUP BY 1, 2 ORDER BY count(*) DESC LIMIT 1",
            (date_key(day),),
        )
        line, op = cur.fetchone()
        params = {"dk": date_key(day), "line": line, "op": op}
        out += [f"`dwh.fact_ride`: {rows:,} rows. Parameters: {params}.", ""]
        out += ["| Query | Index | With index | Without index |", "|---|---|---|---|"]
        details = []
        for title, index, sql in PG_CASES:
            with_idx = explain(cur, sql, params)
            cur.execute("SAVEPOINT no_index")
            cur.execute(f"DROP INDEX dwh.{index}")
            without_idx = explain(cur, sql, params)
            cur.execute("ROLLBACK TO SAVEPOINT no_index")
            out.append(
                f"| {title} | `{index}` | {top_node(with_idx)}, {exec_ms(with_idx)} ms "
                f"| {top_node(without_idx)}, {exec_ms(without_idx)} ms |"
            )
            details += [f"### {title}", "", "```sql", sql, "```", "", "With the index:", "",
                        "```", with_idx, "```", "", "Without it:", "", "```", without_idx,
                        "```", ""]  # fmt: skip
        conn.rollback()
    conn.close()
    return [*out, "", *details]


def mongo_section(day: date) -> list[str]:
    # GPS pings by day + line: the access pattern of line selection and of per-line checks.
    coll = MongoClient(config.MONGO_URI)[config.MONGO_RAW_DB]["vehicle_pings"]
    latest = coll.find_one({"line_ref": {"$ne": None}}, sort=[("service_date", -1)])
    if latest is None:
        return ["## MongoDB (raw zone)", "", "No pings loaded yet.", ""]
    flt = {"service_date": latest["service_date"], "line_ref": latest["line_ref"]}
    total = coll.estimated_document_count()

    def stats(cursor) -> tuple[str, int, int, int]:  # type: ignore[no-untyped-def]
        plan = cursor.explain()
        es = plan["executionStats"]
        stage = plan["queryPlanner"]["winningPlan"]
        while "inputStage" in stage:
            stage = stage["inputStage"]
        return stage["stage"], es["totalDocsExamined"], es["nReturned"], es["executionTimeMillis"]

    with_idx = stats(coll.find(flt))
    without = stats(coll.find(flt).hint([("$natural", 1)]))
    return [
        "## MongoDB (raw zone)",
        "",
        f"`transit_raw.vehicle_pings`: {total:,} documents. Filter: `{flt}`.",
        "",
        "| Plan | Stage | Docs examined | Returned | Time |",
        "|---|---|---|---|---|",
        f"| index `service_date_1_line_ref_1` | {with_idx[0]} | {with_idx[1]:,} | {with_idx[2]:,} "
        f"| {with_idx[3]} ms |",
        f"| forced collection scan | {without[0]} | {without[1]:,} | {without[2]:,} "
        f"| {without[3]} ms |",
        "",
    ]


INTRO = """# Performance (bonus 9)

Generated by `python -m scripts.perf_report --date {day}` on real data. Every query the
pipeline runs filters by a service date, and the star-schema facts are read by line and
by operator; the indexes below exist for exactly those access paths
([dwh_schema.sql](../docker/postgres/sql/dwh_schema.sql),
[init-users.js](../docker/mongo/init-users.js)).

Reading the numbers: with a few thousand rows a sequential scan is already fast, so the
absolute gain is small - what matters is the plan. With the index the cost grows with the
rows *returned*; without it, with the rows *stored*. One service date is ~4k ride rows for
60 lines; a year for all ~8k lines is in the hundreds of millions, where the difference is
seconds vs. minutes. Note the partial index `ix_fact_ride_missed` only stores missed rides
(~2-4% of rows), so it is tiny and still serves the most common question.
"""


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--date", type=date.fromisoformat, required=True)
    day = parser.parse_args().date
    text = "\n".join([INTRO.format(day=day), *postgres_section(day), *mongo_section(day)])
    OUT.parent.mkdir(exist_ok=True)
    OUT.write_text(text, encoding="utf-8")
    print(f"Wrote {OUT}")


if __name__ == "__main__":
    main()
