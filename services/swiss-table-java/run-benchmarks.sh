#!/usr/bin/env bash
# Build the benchmark JAR and run the full JMH suite.
# Requires JDK 21+.
#
# Usage:
#   ./run-benchmarks.sh                # full run
#   ./run-benchmarks.sh GetBenchmark   # only the Get benchmark
#
set -euo pipefail

cd "$(dirname "$0")"

mvn -q clean package -DskipTests

FILTER="${1:-}"

java --add-modules jdk.incubator.vector \
     -jar target/benchmarks.jar \
     ${FILTER} \
     -rf json -rff results.json
