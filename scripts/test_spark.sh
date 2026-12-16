#!/usr/bin/env bash
# Runs the Spark transformation tests inside the Spark cluster image (Python 3.10 + Java 17),
# i.e. in the same environment the jobs run in. Build the image first:
#   docker compose --profile batch build spark-master
set -euo pipefail
cd "$(dirname "$0")/.."
MSYS_NO_PATHCONV=1 docker run --rm -u root -v "$(pwd):/work" -w /work --entrypoint bash \
  data-pipeline-poc/spark:local -c '
    pip install -q pytest==8.3.4 2>/dev/null
    export PYTHONPATH=/work:/opt/spark/python:$(ls /opt/spark/python/lib/py4j-*.zip)
    python3 -m pytest -q -p no:cacheprovider tests/test_spark_transforms.py'
