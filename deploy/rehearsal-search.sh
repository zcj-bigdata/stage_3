#!/usr/bin/env bash
# Local rehearsal of the search side on ONE computer (process scaling, not the evaluated
# deployment): two indexers and two search replicas of the given design, the indexing
# benchmark measuring freshness ON THE SEARCH REPLICAS, then a search load on replica 1,
# optionally killing replica 2 (kill -9) in the middle.
#
#   deploy/rehearsal-search.sh A            # design A, 60 books
#   deploy/rehearsal-search.sh B 100        # design B, 100 books
#   deploy/rehearsal-search.sh A 60 kill    # search-2 killed during the load
#
# If a gateway is running (docker compose -f deploy/gateway/docker-compose.yml up -d) set
# CONSUL_URL=http://127.0.0.1:8500 GATEWAY=http://127.0.0.1:8080: the replicas register in
# Consul and the load goes through the gateway (ADVERTISED_HOST must then be reachable from
# the containers, e.g. ADVERTISED_HOST=host.docker.internal on Docker Desktop).
#
# Results: data/rehearsal-search/<run-id>/ (ignored by git).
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
BOOKS="${2:-60}"
FAULT="${3:-}"
cd "$(dirname "$0")/.."

IJAR=indexing-service/target/indexing-service-1.0.0.jar
SJAR=search-service/target/search-service-1.0.0.jar
[ -f "$IJAR" ] && [ -f "$SJAR" ] || { echo "Build first: ./mvnw -q package -DskipTests"; exit 1; }

RUN="search-${DESIGN}-$(date +%Y%m%d-%H%M%S)"
BASE="data/rehearsal-search/${RUN}"
MEMBERS="127.0.0.1:5901,127.0.0.1:5902"
HOST="${ADVERTISED_HOST:-127.0.0.1}"
mkdir -p "$BASE"
FIRST_ID=$(( (RANDOM % 900 + 100) * 1000 ))

echo "== ${RUN}: design ${DESIGN}, ${BOOKS} books (ids from ${FIRST_ID}), fault: ${FAULT:-none}"
java -cp "$IJAR" com.zcj.indexing.tools.PrepareCorpus \
    --datalake "$BASE/datalake" --books "$BOOKS" --first-id "$FIRST_ID" --corpus "$BASE/corpus.csv"

start_indexer() {
    INDEXING_MODE=cluster INDEXING_DESIGN="$DESIGN" WORKER_ID="$1" PORT="$2" HZ_PORT="$3" \
    HZ_CLUSTER_NAME="$RUN" HZ_MEMBERS="$MEMBERS" ADVERTISED_URL="http://127.0.0.1:$2" \
    DATALAKE_PATH="$BASE/datalake" SHARD_DIR="$BASE/$1/shards" EVIDENCE_DIR="$BASE/evidence" \
    OWNER_TTL_SECONDS=5 TASK_LEASE_SECONDS=20 \
    java -Xmx1g -jar "$IJAR" > "$BASE/$1.log" 2>&1 &
    echo $!
}
start_search() {
    SEARCH_DESIGN="$DESIGN" WORKER_ID="$1" PORT="$2" HZ_PORT=5911 \
    HZ_CLUSTER_NAME="$RUN" HZ_MEMBERS="$MEMBERS" ADVERTISED_URL="http://$HOST:$2" \
    SEARCH_DATA_DIR="$BASE/$1/search" EVIDENCE_DIR="$BASE/evidence" \
    SEARCH_MAX_STALENESS_SECONDS=10 CONSUL_URL="${CONSUL_URL:-}" \
    java -Xmx1g -jar "$SJAR" > "$BASE/$1.log" 2>&1 &
    echo $!
}

I1=$(start_indexer index-1 7202 5901)
I2=$(start_indexer index-2 7212 5902)
cleanup() {
    hard_kill "$I1" "$I2" "${S1:-}" "${S2:-}"
}
trap cleanup EXIT
for i in $(seq 1 60); do
    curl -sf http://127.0.0.1:7202/status > /dev/null && curl -sf http://127.0.0.1:7212/status > /dev/null && break
    sleep 1
done
S1=$(start_search search-1 7203)
S2=$(start_search search-2 7213)
echo "== indexers ${I1} ${I2}, search replicas ${S1} ${S2}"
for i in $(seq 1 60); do
    curl -sf http://127.0.0.1:7203/status > /dev/null && curl -sf http://127.0.0.1:7213/status > /dev/null && break
    sleep 1
done
sleep 8   # cluster formed, shards balanced

# Indexing with freshness measured on the two search replicas (Stage 2 search contract)
java -cp "$IJAR" com.zcj.indexing.tools.IndexBenchmark \
    --run-id "$RUN" --design "$DESIGN" --corpus "$BASE/corpus.csv" \
    --cluster "$RUN" --members "$MEMBERS" \
    --indexers "http://127.0.0.1:7202,http://127.0.0.1:7212" \
    --backends "http://127.0.0.1:7203/search?q={q}&limit=5,http://127.0.0.1:7213/search?q={q}&limit=5" \
    --freshness-sample 10 --timeout 300 \
    --out "$BASE/results" --note "local search rehearsal" > "$BASE/index-benchmark.log" 2>&1 || true
tail -n 4 "$BASE/index-benchmark.log"
curl -s http://127.0.0.1:7203/ready; echo
curl -s http://127.0.0.1:7213/ready; echo

# Search load: through the gateway if there is one, else directly on replica 1
if [ -n "${GATEWAY:-}" ]; then
    TARGET="$GATEWAY"; PREFIX="/api"
else
    TARGET="http://127.0.0.1:7203"; PREFIX="none"
fi
java -cp "$SJAR" com.zcj.search.tools.GatewayLoad --run-id "$RUN-load" --design "$DESIGN" \
    --gateway "$TARGET" --prefix "$PREFIX" --rate 20 --duration 30 --warmup 5 \
    --out "$BASE/results" > "$BASE/search-load.log" 2>&1 &
LOAD=$!
if [ "$FAULT" = "kill" ]; then
    sleep 15
    echo "== $(date +%H:%M:%S) kill -9 search-2 (pid ${S2})" | tee "$BASE/fault.txt"
    hard_kill "$S2"
fi
wait "$LOAD" || true
tail -n 2 "$BASE/search-load.log"
echo "== evidence: $BASE/evidence/   results: $BASE/results/"
