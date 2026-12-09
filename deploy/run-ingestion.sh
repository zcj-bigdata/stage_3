#!/usr/bin/env bash
# Starts one ingestion worker (crawler) of the cluster on this computer.
#   deploy/run-ingestion.sh <worker-id> <http-port> <hazelcast-port>
# Every other setting comes from the environment (see IngestionClusterSettings), e.g.
#   HZ_MEMBERS=10.0.0.11:5701,10.0.0.12:5701 HZ_PUBLIC_ADDRESS=10.0.0.11 \
#   ADVERTISED_URL=http://10.0.0.11:7001 BOOK_SOURCE=corpus deploy/run-ingestion.sh ing-pc11 7001 5711
# HZ_MEMBERS lists the data members (the indexers): an ingestion worker is a lite member
# by default and needs at least one data member in the cluster.
set -euo pipefail
WORKER_ID="${1:?worker id}"
PORT="${2:-7001}"
HZ_PORT="${3:-5711}"
cd "$(dirname "$0")/.."
export INGESTION_MODE=cluster
export WORKER_ID PORT HZ_PORT
export HZ_MEMBERS="${HZ_MEMBERS:-127.0.0.1}"
export ADVERTISED_URL="${ADVERTISED_URL:-http://127.0.0.1:${PORT}}"
export INDEX_SHARDS="${INDEX_SHARDS:-4}"
export DATALAKE_PATH="${DATALAKE_PATH:-data/${WORKER_ID}/datalake}"
export EVIDENCE_DIR="${EVIDENCE_DIR:-data/evidence}"
exec java -jar ingestion-service/target/ingestion-service-1.0.0.jar
