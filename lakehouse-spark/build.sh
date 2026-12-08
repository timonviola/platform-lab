#!/usr/bin/env bash
# Builds the lakehouse-spark fat jar (sbt assembly) and bakes it into a Spark
# base image, tagged paper-company/spark-jobs:dev (matches what the root
# Makefile's `load-images`/`spark-simple`/`spark-heavy` targets expect).
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"

echo "==> sbt assembly (fat jar)"
sbt -batch assembly

JAR=target/scala-2.12/lakehouse-spark-assembly.jar
if [[ ! -f "$JAR" ]]; then
  echo "error: expected fat jar at $JAR, sbt assembly did not produce it" >&2
  exit 1
fi
echo "    built: $JAR ($(du -h "$JAR" | cut -f1))"

echo "==> docker build -t paper-company/spark-jobs:dev"
docker build -t paper-company/spark-jobs:dev .

echo "==> done. Load into kind with:"
echo "    kind load docker-image paper-company/spark-jobs:dev --name <cluster-name>"
