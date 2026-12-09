#!/usr/bin/env bash
# Starts the ingestion worker of THIS computer for a lab run (reads deploy/lab/cluster.env).
#   deploy/lab/ingestion.sh <ip-of-this-computer> [worker-id]
# The worker joins the Hazelcast cluster of the indexers (MEMBERS) as a lite member, takes
# books from ingest-tasks, stores each one on INGEST_REPLICAS computers and enqueues its
# indexing task. It can run on the same computer as an indexer and a search replica.
# Stop it with Ctrl+C (clean stop: leaves the pool at once) or kill -9 (fault test: its
# tasks are requeued when their lease expires, its copies are re-created by the others).
set -euo pipefail
cd "$(dirname "$0")/../.."
ENV_FILE=deploy/lab/cluster.env
if [ ! -f "$ENV_FILE" ]; then
    echo "Copy deploy/lab/cluster.env.example to deploy/lab/cluster.env and edit it first."
    exit 1
fi
. "$ENV_FILE"
IP="${1:?ip address of this computer}"
ID="${2:-ing-$(hostname -s)}"
JAR=ingestion-service/target/ingestion-service-1.0.0.jar
[ -f "$JAR" ] || { echo "Build first: ./mvnw -q package -DskipTests"; exit 1; }

# Comparable baseline: every run starts with an empty local datalake on this worker
rm -rf "data/lab/$ID/datalake"
mkdir -p "data/lab/$ID" data/lab/evidence

export INGESTION_MODE=cluster WORKER_ID="$ID"
export PORT="${INGESTION_PORT:-7001}" HZ_PORT="${INGEST_HZ_PORT:-5711}" HZ_CLUSTER_NAME="$CLUSTER" HZ_MEMBERS="$MEMBERS"
export HZ_PUBLIC_ADDRESS="$IP" ADVERTISED_URL="http://$IP:${INGESTION_PORT:-7001}"
export INDEX_SHARDS="$SHARDS" INGEST_REPLICAS="${INGEST_REPLICAS:-2}" INGEST_THREADS="${INGEST_THREADS:-4}"
export INGEST_LEASE_SECONDS="${INGEST_LEASE_SECONDS:-60}" WORKER_TTL_SECONDS="${WORKER_TTL_SECONDS:-10}"
export BOOK_SOURCE="${BOOK_SOURCE:-corpus}" CORPUS_FIRST_ID="${INGEST_FIRST_ID:-200000}" SAMPLE_DATA=sample_data
export DATALAKE_PATH="data/lab/$ID/datalake" EVIDENCE_DIR="data/lab/evidence"

echo "== $(date -u +%FT%TZ) ingestion worker $ID on $IP, cluster $CLUSTER, members $MEMBERS, replicas $INGEST_REPLICAS"
echo "== log: data/lab/$ID.log   status: curl http://$IP:$PORT/ingest/cluster/status"
java -Xmx"${INGEST_HEAP:-1g}" -jar "$JAR" 2>&1 | tee -a "data/lab/$ID.log"
