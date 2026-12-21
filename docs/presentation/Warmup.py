"""Start the local Naya transit demo and open the presentation tabs. Run with Python 3.10+."""

import argparse
import datetime as dt
import json
import logging
import os
import shutil
import subprocess
import time
from pathlib import Path
from urllib.request import Request, urlopen

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
DOCKER = shutil.which("docker.exe") or str(
    Path(os.environ["LOCALAPPDATA"]) / "Programs/DockerDesktop/resources/bin/docker.exe"
)
MAP = "http://localhost:5601/app/maps/map/israel-live-buses"
DISCOVER = "http://localhost:5601/app/discover#/?_g=(refreshInterval:(pause:!f,value:30000),time:(from:now-15m,to:now))&_a=(columns:!(service,level,message),dataSource:(dataViewId:pipeline-logs,type:dataView),index:pipeline-logs,query:(language:kuery,query:'service%20:%20%22es-sink%22'))"
PORTS = {"airflow-webserver": 8088, "dashboard": 8501, "kafka-ui": 8080}
COMPOSE = ("compose", "--profile", "batch", "--profile", "spark")


def tabs():
    return [
        f"http://localhost:{PORTS['airflow-webserver']}/dags/transit_daily_batch/grid",
        f"http://localhost:{PORTS['dashboard']}/",
        MAP,
        DISCOVER,
        f"http://localhost:{PORTS['kafka-ui']}/ui/clusters/local-poc/all-topics",
    ]


def docker(*args, timeout=30):
    result = subprocess.run(
        [DOCKER, *args],
        cwd=ROOT,
        capture_output=True,
        timeout=timeout,
        creationflags=subprocess.CREATE_NO_WINDOW,
        check=True,
    )
    return result.stdout.decode("utf-8", errors="replace")


def ready():
    try:
        states = [
            json.loads(line)
            for line in docker(*COMPOSE, "ps", "-a", "--format", "json").splitlines()
            if line.strip()
        ]
        active = {
            s["Service"]
            for s in states
            if s["State"] == "running" and s["Health"] in ("", "healthy")
        }
        jobs = {s["Service"] for s in states if s["State"] == "exited" and s["ExitCode"] == 0}
        expected = set(docker(*COMPOSE, "config", "--services").split())
        expected.update(("airflow-webserver", "airflow-scheduler", "dashboard", "spark-streaming"))
        missing = expected - active - (jobs & {"setup", "airflow-init", "minio-init"})
        if missing:
            logging.info("Waiting for %s", ", ".join(sorted(missing)))
            return False
        targets = {"airflow-webserver": 8080, "dashboard": 8501, "kafka-ui": 8080}
        for state in states:
            service = state["Service"]
            for port in state.get("Publishers") or []:
                if (
                    service in targets
                    and port["TargetPort"] == targets[service]
                    and port["PublishedPort"]
                ):
                    PORTS[service] = int(port["PublishedPort"])
        for url in (
            f"http://localhost:{PORTS['airflow-webserver']}/health",
            f"http://localhost:{PORTS['dashboard']}/_stcore/health",
            "http://localhost:5601/api/status",
            f"http://localhost:{PORTS['kafka-ui']}/",
        ):
            with urlopen(url, timeout=6) as response:
                if url.endswith("/health") and "_stcore" not in url:
                    health = json.load(response)
                    if any(
                        health[key]["status"] != "healthy" for key in ("metadatabase", "scheduler")
                    ):
                        return False
                if (
                    "5601" in url
                    and json.load(response)["status"]["overall"]["level"] != "available"
                ):
                    return False
        logging.info("Ready: %d running services and %d completed jobs", len(active), len(jobs))
        return True
    except (OSError, KeyError, ValueError, subprocess.SubprocessError):
        return False


def recent_counts():
    counts = {}
    for idx, field in (
        ("poc-transit-buses", "timestamp"),
        ("poc-transit-line-speed", "window_end"),
        ("pipeline-logs", "@timestamp"),
    ):
        req = Request(
            "http://localhost:9200/" + idx + "/_count",
            data=json.dumps(
                {"query": {"range": {field: {"gte": "now-20m", "lte": "now+5m"}}}}
            ).encode(),
            headers={"Content-Type": "application/json"},
        )
        try:
            with urlopen(req, timeout=6) as response:
                n = json.load(response)["count"]
        except (OSError, ValueError, KeyError):
            n = 0
        logging.info("%s recent documents: %d", idx, n)
        counts[idx] = n
    return counts


def recent():
    return all(recent_counts().values())


def ensure_ready():
    if not (ROOT / "docker-compose.yml").exists():
        raise FileNotFoundError("Project folder missing")
    try:
        docker("info", "--format", "{{.ServerVersion}}", timeout=12)
    except subprocess.SubprocessError:
        docker("desktop", "start", timeout=270)
    if ready():
        return
    logging.info("Starting the transit stack. First launch may take several minutes.")
    docker(*COMPOSE, "up", "-d", timeout=720)
    for _ in range(60):
        if ready():
            return
        time.sleep(5)
    raise TimeoutError("Services not ready")


def run():
    parser = argparse.ArgumentParser()
    parser.add_argument("--check", action="store_true")
    parser.add_argument("--scheduled", action="store_true")
    args = parser.parse_args()
    logging.basicConfig(
        filename=HERE / "demo-warmup.log", format="%(asctime)s %(message)s", level=logging.INFO
    )
    if args.scheduled and not (
        dt.datetime(2027, 2, 10, 16, 44) <= dt.datetime.now() <= dt.datetime(2027, 2, 10, 21, 30)
    ):
        return 0
    logging.info("Checking presentation environment")
    if args.check:
        return 0 if ready() and recent() else 1
    try:
        ensure_ready()
        for url in tabs():
            os.startfile(url)
        for _ in range(20):
            if recent():
                logging.info("Demo ready. Refresh Streamlit before presenting.")
                return 0
            time.sleep(15)
        logging.warning("Live data incomplete")
    except Exception as exc:
        logging.error("Startup problem: %s", type(exc).__name__)
    os.startfile(str(HERE / "Final" / "Offline-demo.html"))
    return 1


if __name__ == "__main__":
    raise SystemExit(run())
