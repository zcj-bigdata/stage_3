#!/usr/bin/env bash
# Starts the search replica of THIS computer for a lab run (design from cluster.env).
#   deploy/lab/search.sh <ip-of-this-computer> [worker-id]
# The replica joins the Hazelcast cluster as a lite member (it stores no partition),
# registers itself in Consul and is routed by the gateway while GET /ready answers 200.
# Stop it with Ctrl+C (clean stop: it leaves the routing pool at once) or kill -9 (fault
# test: it leaves the pool when its readiness check fails).
set -euo pipefail
cd "$(dirname "$0")/../.."
ENV_FILE=deploy/lab/cluster.env
if [ ! -f "$ENV_FILE" ]; then
    echo "Copy deploy/lab/cluster.env.example to deploy/lab/cluster.env and edit it first."
    exit 1
fi
. "$ENV_FILE"
IP="${1:?ip address of this computer}"
ID="${2:-search-$(hostname -s)}"
JAR=search-service/target/search-service-1.0.0.jar
[ -f "$JAR" ] || { echo "Build first: ./mvnw -q package -DskipTests"; exit 1; }

mkdir -p "data/lab/$ID" data/lab/evidence

export SEARCH_DESIGN="$DESIGN" WORKER_ID="$ID"
export PORT="$SEARCH_PORT" HZ_PORT HZ_CLUSTER_NAME="$CLUSTER" HZ_MEMBERS="$MEMBERS"
export HZ_PUBLIC_ADDRESS="$IP" ADVERTISED_URL="http://$IP:$SEARCH_PORT"
export INDEX_SHARDS="$SHARDS" SEARCH_MAX_STALENESS_SECONDS
export SEARCH_DATA_DIR="data/lab/$ID/search" EVIDENCE_DIR="data/lab/evidence"
export CONSUL_URL

echo "== $(date -u +%FT%TZ) search replica $ID on $IP, design $DESIGN, cluster $CLUSTER, Consul $CONSUL_URL"
echo "== log: data/lab/$ID.log   ready: curl http://$IP:$SEARCH_PORT/ready"
java -Xmx"$SEARCH_HEAP" -jar "$JAR" 2>&1 | tee -a "data/lab/$ID.log"
