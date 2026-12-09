#!/usr/bin/env bash
# Runs a measurement tool of the ingestion service from the repository root.
#   deploy/ingest-tool.sh IngestBenchmark --run-id ING-2n-r1 --first-id 200000 --books 200 --members ... --workers ...
#   deploy/ingest-tool.sh IngestCheck     --first-id 200000 --books 200 --members ... --out .../ingest-integrity.csv
#   deploy/ingest-tool.sh IngestMatrix    --workers http://10.0.0.11:7001,... --run ING-2n-r1 --out ...
set -euo pipefail
TOOL="${1:?tool: IngestBenchmark | IngestCheck | IngestMatrix}"
shift
cd "$(dirname "$0")/.."
exec java -cp ingestion-service/target/ingestion-service-1.0.0.jar "com.zcj.ingestion.tools.${TOOL}" "$@"
