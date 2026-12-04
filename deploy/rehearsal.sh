#!/usr/bin/env bash
# Local rehearsal of the indexing experiments on ONE computer (process scaling, not the
# evaluated deployment): prepares a corpus, starts two indexers of the given design,
# runs the benchmark, optionally kills one indexer in the middle (kill -9), and runs
# the integrity check at the end.
#
#   deploy/rehearsal.sh A            # design A, 100 books, no fault
#   deploy/rehearsal.sh B 200        # design B, 200 books
#   deploy/rehearsal.sh A 200 kill   # design A, 200 books, worker-1 killed after 4 s
#
# Results: data/rehearsal/<run-id>/ (logs, corpus, results/<run-id>/*.csv). Ignored by git.
# Works with the bash 3.2 of macOS.
set -euo pipefail

DESIGN="${1:?design: A or B}"
BOOKS="${2:-100}"
FAULT="${3:-}"
cd "$(dirname "$0")/.."

JAR=indexing-service/target/indexing-service-1.0.0.jar
if [ ! -f "$JAR" ]; then
    echo "Build first: ./mvnw -q package -DskipTests"
    exit 1
fi

RUN="local-${DESIGN}-$(date +%Y%m%d-%H%M%S)"
BASE="data/rehearsal/${RUN}"
MEMBERS="127.0.0.1:5801,127.0.0.1:5802"
mkdir -p "$BASE"
FIRST_ID=$(( (RANDOM % 900 + 100) * 1000 ))

echo "== ${RUN}: design ${DESIGN}, ${BOOKS} books (ids from ${FIRST_ID}), fault: ${FAULT:-none}"
java -cp "$JAR" com.zcj.indexing.tools.PrepareCorpus \
    --datalake "$BASE/datalake" --books "$BOOKS" --first-id "$FIRST_ID" --corpus "$BASE/corpus.csv"

start_indexer() {
    INDEXING_MODE=cluster INDEXING_DESIGN="$DESIGN" WORKER_ID="$1" PORT="$2" HZ_PORT="$3" \
    HZ_CLUSTER_NAME="$RUN" HZ_MEMBERS="$MEMBERS" ADVERTISED_URL="http://127.0.0.1:$2" \
    DATALAKE_PATH="$BASE/datalake" SHARD_DIR="$BASE/$1/shards" EVIDENCE_DIR="$BASE/evidence" \
    OWNER_TTL_SECONDS=5 TASK_LEASE_SECONDS=20 \
    java -Xmx1g -jar "$JAR" > "$BASE/$1.log" 2>&1 &
    echo $!
}

P1=$(start_indexer worker-1 7102 5801)
P2=$(start_indexer worker-2 7112 5802)
cleanup() {
    kill "$P1" "$P2" 2>/dev/null || true
}
trap cleanup EXIT

echo "== waiting for the two indexers (pids ${P1}, ${P2})"
for i in $(seq 1 60); do
    if curl -sf http://127.0.0.1:7102/status > /dev/null && curl -sf http://127.0.0.1:7112/status > /dev/null; then
        break
    fi
    sleep 1
done
sleep 8   # cluster formed and shards balanced (TTL 5 s)
curl -s http://127.0.0.1:7102/index/cluster/status > "$BASE/status-before-worker-1.json" || true
curl -s http://127.0.0.1:7112/index/cluster/status > "$BASE/status-before-worker-2.json" || true

BACKENDS=""
if [ "$DESIGN" = "B" ]; then
    BACKENDS="memory"
fi

java -cp "$JAR" com.zcj.indexing.tools.IndexBenchmark \
    --run-id "$RUN" --design "$DESIGN" --corpus "$BASE/corpus.csv" \
    --cluster "$RUN" --members "$MEMBERS" \
    --indexers "http://127.0.0.1:7102,http://127.0.0.1:7112" \
    --backends "$BACKENDS" --freshness-sample 10 --timeout 300 \
    --out "$BASE/results" --note "local rehearsal, 2 processes on 1 computer" > "$BASE/benchmark.log" 2>&1 &
BENCH=$!

CHECK_MEMBERS="$MEMBERS"
if [ "$FAULT" = "kill" ]; then
    sleep 4
    echo "== $(date +%H:%M:%S) kill -9 worker-1 (pid ${P1})" | tee "$BASE/fault.txt"
    kill -9 "$P1" || true
    CHECK_MEMBERS="127.0.0.1:5802"
fi

echo "== benchmark running (log: $BASE/benchmark.log)"
BENCH_EXIT=0
wait "$BENCH" || BENCH_EXIT=$?
tail -n 6 "$BASE/benchmark.log"

echo "== integrity check"
CHECK_EXIT=0
java -cp "$JAR" com.zcj.indexing.tools.IntegrityCheck \
    --design "$DESIGN" --corpus "$BASE/corpus.csv" \
    --expected "$BASE/results/$RUN/books.csv" \
    --cluster "$RUN" --members "$CHECK_MEMBERS" \
    --out "$BASE/results/$RUN/integrity.csv" > "$BASE/integrity.log" 2>&1 || CHECK_EXIT=$?
grep "INTEGRITY" "$BASE/integrity.log" || tail -n 20 "$BASE/integrity.log"

grep -h "acquired shard\|lost shard\|rebuilt shard\|synchronized shard\|expired on" "$BASE"/worker-*.log \
    > "$BASE/takeover-events.txt" 2>/dev/null || true
echo "== takeover events: $(wc -l < "$BASE/takeover-events.txt" | tr -d ' ') lines in $BASE/takeover-events.txt"
echo "== benchmark exit ${BENCH_EXIT} (0 = every book published), integrity exit ${CHECK_EXIT} (0 = no loss)"
echo "== results: $BASE/results/$RUN/"
