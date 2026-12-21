"""Launch the guided local demo. Only the existing services access the warehouse."""

import argparse
import datetime as dt
import json
import logging
import os
import subprocess
import time

import Warmup as warm

DAY = "2026-12-15"
LINE = "143"
OFFLINE = warm.HERE / "Final" / "Offline-demo.html"


def inspect_data():
    # Use the same imported queries and quality checks as the dashboard and DAG.
    checks = warm.docker(
        *warm.COMPOSE,
        "exec",
        "-T",
        "-e",
        "PGOPTIONS=-cdefault_transaction_read_only=on",
        "airflow-scheduler",
        "python",
        "-c",
        """
import datetime, json, sys
import psycopg2
from batch.quality import run_checks
from common import config
with psycopg2.connect(host=config.DWH_HOST, port=config.DWH_PORT, dbname=config.DWH_DB,
                      user=config.DWH_USER, password=config.DWH_PASSWORD) as conn:
    print(json.dumps(run_checks(conn, datetime.date.fromisoformat(sys.argv[1]))))
""",
        DAY,
    )
    summary = warm.docker(
        *warm.COMPOSE,
        "exec",
        "-T",
        "dashboard",
        "python",
        "-c",
        """
import datetime, json, sys
from dashboard.data import fetch_daily_trends, fetch_stop_delays
day, line = datetime.date.fromisoformat(sys.argv[1]), sys.argv[2]
days = fetch_daily_trends()
stops = fetch_stop_delays(day)
print(json.dumps(dict(days=len(days), date=any(r["full_date"] == day for r in days),
                      stops=sum(str(r["line_number"]) == line for r in stops))))
""",
        DAY,
        LINE,
    )
    return dict(json.loads(summary), checks=json.loads(checks))


def launch():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", action="store_true", help="Check only. No startup or browser.")
    parser.add_argument("--no-open", action="store_true", help="Prepare without opening a browser.")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    page = warm.HERE / "Live-demo.html"
    try:
        print("Transit demo | Checking Docker and local services...", flush=True)
        if args.check:
            if not warm.ready():
                print("Services unavailable. Run Live-Demo.cmd to start them.")
                return 1
        else:
            warm.ensure_ready()

        data = inspect_data()
        failures = [name for name, count in data["checks"] if count]
        print(f"{DAY} | {data['days']} service days | {data['stops']} stops for line {LINE}")
        print(f"Quality: {len(data['checks']) - len(failures)}/{len(data['checks'])} passed")
        for name in failures:
            print("FAILED:", name)
        if not data["date"] or not data["stops"]:
            raise RuntimeError("Missing historical sample for this date or line")

        counts = warm.recent_counts()
        if not args.check and not all(counts.values()):
            print("Waiting up to 90 seconds for recent events...", flush=True)
            for _ in range(6):
                time.sleep(15)
                counts = warm.recent_counts()
                if all(counts.values()):
                    break
        complete = bool(data["checks"]) and not failures and all(counts.values())
        if args.check:
            return 0 if complete else 1
        airflow, dashboard, kibana, logs, kafka = warm.tabs()
        data.update(
            day=DAY,
            line=LINE,
            time=dt.datetime.now().strftime("%d.%m.%Y %H:%M"),
            counts=counts,
            airflow=airflow,
            dashboard=dashboard,
            kibana=kibana,
            logs=logs,
            kafka=kafka,
        )
        template = (warm.HERE / "Guide.template.html").read_text(encoding="utf-8")
        payload = json.dumps(data, ensure_ascii=True).replace("<", "\\u003c")
        page.write_text(template.replace("/*DEMO_DATA*/", payload), encoding="utf-8")
        print("Ready." if complete else "Check warnings in the guide.")
    except (OSError, ValueError, KeyError, RuntimeError, subprocess.SubprocessError) as exc:
        # Never echo Docker commands, connection strings or database errors to the audience.
        print(
            "Demo unavailable:", str(exc) if isinstance(exc, RuntimeError) else type(exc).__name__
        )
        if not args.check and not args.no_open and OFFLINE.is_file():
            os.startfile(str(OFFLINE))
        return 1
    if not args.no_open:
        os.startfile(str(page))
    return 0


if __name__ == "__main__":
    raise SystemExit(launch())
