#!/usr/bin/env bash
# Runs a measurement tool of the indexing service from the repository root.
#   deploy/tool.sh PrepareCorpus  --datalake datalake --books 200 --first-id 100000 --corpus docs/benchmarks/stage3/corpus-100000.csv
#   deploy/tool.sh IndexBenchmark --run-id A-2n-r1 --design A --corpus ... --members ... --indexers ... --backends ...
#   deploy/tool.sh IntegrityCheck --design A --corpus ... --expected docs/benchmarks/stage3/A-2n-r1/books.csv --members ...
set -euo pipefail
TOOL="${1:?tool: PrepareCorpus | IndexBenchmark | IntegrityCheck | NodeTaskMatrix}"
shift
cd "$(dirname "$0")/.."
exec java -cp indexing-service/target/indexing-service-1.0.0.jar "com.zcj.indexing.tools.${TOOL}" "$@"
