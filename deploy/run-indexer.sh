#!/usr/bin/env bash
# Starts one indexer (design A by default; INDEXING_DESIGN=B for the in-memory index).
#   deploy/run-indexer.sh <worker-id> <http-port> <hazelcast-port>
# Every other setting comes from the environment (see ClusterSettings), for example:
#   HZ_MEMBERS=10.0.0.11,10.0.0.12,10.0.0.13 HZ_PUBLIC_ADDRESS=10.0.0.11 \
#   ADVERTISED_URL=http://10.0.0.11:7002 DATALAKE_PATH=/shared/datalake \
#   deploy/run-indexer.sh lab-pc-11 7002 5701
set -euo pipefail
WORKER_ID="${1:?worker id}"
PORT="${2:-7002}"
HZ_PORT="${3:-5701}"
cd "$(dirname "$0")/.."
export INDEXING_MODE=cluster
export WORKER_ID PORT HZ_PORT
export HZ_MEMBERS="${HZ_MEMBERS:-127.0.0.1}"
export ADVERTISED_URL="${ADVERTISED_URL:-http://127.0.0.1:${PORT}}"
export INDEX_SHARDS="${INDEX_SHARDS:-4}"
export INDEXING_DESIGN="${INDEXING_DESIGN:-A}"
export SHARD_DIR="${SHARD_DIR:-data/${WORKER_ID}/shards}"
export EVIDENCE_DIR="${EVIDENCE_DIR:-data/evidence}"
exec java -jar indexing-service/target/indexing-service-1.0.0.jar
