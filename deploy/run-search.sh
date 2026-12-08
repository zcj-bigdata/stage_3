#!/usr/bin/env bash
# Starts one search replica of the cluster (development, one computer).
#   deploy/run-search.sh <worker-id> <http-port> [A|B]
# Every other setting comes from the environment (see SearchClusterSettings), e.g.
#   HZ_MEMBERS=127.0.0.1:5701 CONSUL_URL=http://127.0.0.1:8500 deploy/run-search.sh search-1 7003 A
set -euo pipefail
WORKER_ID="${1:?worker id}"
PORT="${2:-7003}"
export SEARCH_DESIGN="${3:-${SEARCH_DESIGN:-A}}"
cd "$(dirname "$0")/.."
export WORKER_ID PORT
export HZ_MEMBERS="${HZ_MEMBERS:-127.0.0.1}"
export HZ_PORT="${HZ_PORT:-5701}"
export ADVERTISED_URL="${ADVERTISED_URL:-http://127.0.0.1:${PORT}}"
export INDEX_SHARDS="${INDEX_SHARDS:-4}"
export SEARCH_DATA_DIR="${SEARCH_DATA_DIR:-data/${WORKER_ID}/search}"
export EVIDENCE_DIR="${EVIDENCE_DIR:-data/evidence}"
exec java -jar search-service/target/search-service-1.0.0.jar
