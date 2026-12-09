#!/usr/bin/env bash
# Local rehearsal of discovery and routing on ONE computer (process scaling, not the
# evaluated deployment). Needs the gateway running:
#   docker compose -f deploy/gateway/docker-compose.yml up -d --build
#
#   deploy/rehearsal-gateway.sh A        # or B
#
# Timeline (search load through the gateway the whole time, 20 req/s):
#   t=0    search-1 registered and routed            (an instance joining)
#   t=10   search-2 starts and joins the pool         (a new instance joining under load)
#   t=30   search-2 killed with kill -9               (an unavailable instance leaving)
#   t=45   search-2 restarted with the same id        (a recovered instance serving again)
#   t=70   end
# Records: routing changes (Consul health + gateway membership, with propagation time),
# every request (status, replica, latency) and the readiness events of each replica.
#
# ADVERTISED_HOST must be reachable from the gateway containers (Docker Desktop:
# host.docker.internal, the default here). Results: data/rehearsal-gateway/<run-id>/.
set -euo pipefail

# kill -9 that also works in Git Bash on Windows, where java.exe runs as a child of the
# launcher: the whole process tree is terminated. On Linux it is a plain kill -9.
hard_kill() {
    for pid in "$@"; do
        [ -n "$pid" ] || continue
        if [ -r "/proc/$pid/winpid" ]; then
            taskkill //F //T //PID "$(cat "/proc/$pid/winpid")" > /dev/null 2>&1 || true
        else
            kill -9 "$pid" 2>/dev/null || true
        fi
    done
}

DESIGN="${1:?design: A or B}"
BOOKS="${2:-40}"
cd "$(dirname "$0")/.."

IJAR=indexing-service/target/indexing-service-1.0.0.jar
SJAR=search-service/target/search-service-1.0.0.jar
[ -f "$IJAR" ] && [ -f "$SJAR" ] || { echo "Build first: ./mvnw -q package -DskipTests"; exit 1; }
CONSUL="${CONSUL_URL:-http://127.0.0.1:8500}"
GATEWAY="${GATEWAY:-http://127.0.0.1:8080}"
OPS="${GATEWAY_OPS:-http://127.0.0.1:8081}"
HOST="${ADVERTISED_HOST:-host.docker.internal}"
curl -sf "$CONSUL/v1/status/leader" > /dev/null || { echo "Consul not reachable at $CONSUL: start the gateway first"; exit 1; }

RUN="gw-${DESIGN}-$(date +%Y%m%d-%H%M%S)"
BASE="data/rehearsal-gateway/${RUN}"
MEMBERS="127.0.0.1:6001,127.0.0.1:6002"
mkdir -p "$BASE"
FIRST_ID=$(( (RANDOM % 900 + 100) * 1000 ))
stamp() { echo "== $(date -u +%H:%M:%S.%3N) $*" | tee -a "$BASE/timeline.txt"; }

java -cp "$IJAR" com.zcj.indexing.tools.PrepareCorpus \
    --datalake "$BASE/datalake" --books "$BOOKS" --first-id "$FIRST_ID" --corpus "$BASE/corpus.csv" > /dev/null

start_indexer() {
    INDEXING_MODE=cluster INDEXING_DESIGN="$DESIGN" WORKER_ID="$1" PORT="$2" HZ_PORT="$3" \
    HZ_CLUSTER_NAME="$RUN" HZ_MEMBERS="$MEMBERS" ADVERTISED_URL="http://127.0.0.1:$2" \
    DATALAKE_PATH="$BASE/datalake" SHARD_DIR="$BASE/$1/shards" EVIDENCE_DIR="$BASE/evidence" \
    OWNER_TTL_SECONDS=5 TASK_LEASE_SECONDS=20 \
    java -Xmx1g -jar "$IJAR" >> "$BASE/$1.log" 2>&1 &
    echo $!
}
start_search() {
    SEARCH_DESIGN="$DESIGN" WORKER_ID="$1" PORT="$2" HZ_PORT=6011 \
    HZ_CLUSTER_NAME="$RUN" HZ_MEMBERS="$MEMBERS" ADVERTISED_URL="http://$HOST:$2" \
    SEARCH_DATA_DIR="$BASE/$1/search" EVIDENCE_DIR="$BASE/evidence" \
    SEARCH_MAX_STALENESS_SECONDS=10 CONSUL_URL="$CONSUL" \
    java -Xmx1g -jar "$SJAR" >> "$BASE/$1.log" 2>&1 &
    echo $!
}
wait_http() {
    for i in $(seq 1 90); do curl -sf "$1" > /dev/null && return 0; sleep 1; done
    echo "timeout waiting for $1"; return 1
}

I1=$(start_indexer index-1 7302 6001)
I2=$(start_indexer index-2 7312 6002)
S1=""; S2=""; WATCH=""
cleanup() {
    hard_kill $WATCH $S1 $S2 $I1 $I2
    # leave Consul clean for the next run
    for id in search-1 search-2; do curl -s -X PUT "$CONSUL/v1/agent/service/deregister/$id" > /dev/null || true; done
}
trap cleanup EXIT
wait_http http://127.0.0.1:7302/status; wait_http http://127.0.0.1:7312/status
sleep 8

java -cp "$SJAR" com.zcj.search.tools.RoutingWatch --run-id "$RUN" --consul "$CONSUL" \
    --gateway-ops "$OPS" --out "$BASE/results" --interval-ms 100 > "$BASE/routing-watch.log" 2>&1 &
WATCH=$!

stamp "start search-1"
S1=$(start_search search-1 7303)
java -cp "$IJAR" com.zcj.indexing.tools.IndexBenchmark \
    --run-id "$RUN-index" --design "$DESIGN" --corpus "$BASE/corpus.csv" \
    --cluster "$RUN" --members "$MEMBERS" --indexers "http://127.0.0.1:7302,http://127.0.0.1:7312" \
    --backends "" --timeout 300 --out "$BASE/results" > "$BASE/index-benchmark.log" 2>&1
for i in $(seq 1 60); do
    curl -sf "$GATEWAY/api/search?q=darcy" > /dev/null && break; sleep 1
done
stamp "search-1 routed, index published ($BOOKS books)"

java -cp "$SJAR" com.zcj.search.tools.GatewayLoad --run-id "$RUN" --design "$DESIGN" \
    --gateway "$GATEWAY" --rate 20 --duration 70 --warmup 0 --out "$BASE/results" > "$BASE/load.log" 2>&1 &
LOAD=$!
sleep 10
stamp "start search-2 (new instance)"
S2=$(start_search search-2 7313)
sleep 20
stamp "kill -9 search-2 (pid $S2)"
hard_kill "$S2"
sleep 15
stamp "restart search-2 (recovered instance, same id)"
S2=$(start_search search-2 7313)
wait "$LOAD" || true
stamp "end of load"
sleep 1

tail -n 1 "$BASE/load.log"
echo "== routing changes:"
cat "$BASE/results/$RUN-routing.csv"
echo "== results in $BASE/results, evidence in $BASE/evidence, gateway log in deploy/gateway/logs/access.jsonl"
