#!/usr/bin/env bash
# Starts the indexer of THIS computer for a lab run, from a clean local state.
#   deploy/lab/indexer.sh <ip-of-this-computer> [worker-id]
# Reads deploy/lab/cluster.env. Stop it with Ctrl+C (clean stop) or kill -9 (fault test).
set -euo pipefail
cd "$(dirname "$0")/../.."
ENV_FILE=deploy/lab/cluster.env
if [ ! -f "$ENV_FILE" ]; then
    echo "Copy deploy/lab/cluster.env.example to deploy/lab/cluster.env and edit it first."
    exit 1
fi
. "$ENV_FILE"
IP="${1:?ip address of this computer, as listed in MEMBERS}"
ID="${2:-idx-$(hostname -s)}"
JAR=indexing-service/target/indexing-service-1.0.0.jar
[ -f "$JAR" ] || { echo "Build first: ./mvnw -q package -DskipTests"; exit 1; }
[ -d "$DATALAKE_PATH" ] || { echo "No corpus in $DATALAKE_PATH: run deploy/lab/corpus.sh first"; exit 1; }

# Comparable baseline: every run starts without local shard copies
rm -rf "data/lab/$ID/shards"
mkdir -p "data/lab/$ID" data/lab/evidence

export INDEXING_MODE=cluster INDEXING_DESIGN="$DESIGN" WORKER_ID="$ID"
export PORT="$INDEXER_PORT" HZ_PORT HZ_CLUSTER_NAME="$CLUSTER" HZ_MEMBERS="$MEMBERS"
export HZ_PUBLIC_ADDRESS="$IP" ADVERTISED_URL="http://$IP:$INDEXER_PORT"
export INDEX_SHARDS="$SHARDS" OWNER_TTL_SECONDS TASK_LEASE_SECONDS PUBLISH_BATCH DATALAKE_PATH
export SHARD_DIR="data/lab/$ID/shards" EVIDENCE_DIR="data/lab/evidence"

echo "== $(date -u +%FT%TZ) indexer $ID on $IP, design $DESIGN, cluster $CLUSTER, members $MEMBERS"
echo "== log: data/lab/$ID.log   status: curl http://$IP:$INDEXER_PORT/index/cluster/status"
java -Xmx"$HEAP" -jar "$JAR" 2>&1 | tee -a "data/lab/$ID.log"
