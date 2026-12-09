#!/usr/bin/env bash
# Local rehearsal of distributed ingestion on ONE computer (process scaling, not the
# evaluated deployment): 2 indexers + 3 ingestion workers, each with its OWN empty datalake
# (no shared folder: indexers read the documents over HTTP from their holders).
#   deploy/rehearsal-ingestion.sh A|B [books]
# Timeline: the benchmark submits the books (--until indexed); at t=FAULT_AT s one ingestion
# worker is killed with kill -9; it is restarted RESTART_AFTER s later. Integrity is
# checked during the fault and after recovery. Results in
# docs/benchmarks/stage3/ingestion-rehearsal/<design>-<timestamp>/.
set -euo pipefail
cd "$(dirname "$0")/.."
DESIGN="${1:-A}"
BOOKS="${2:-150}"
FIRST=300000
FAULT_AT="${FAULT_AT:-4}"
RESTART_AFTER="${RESTART_AFTER:-15}"
RUN="ING-$DESIGN-$(date -u +%Y%m%d-%H%M%S)"
OUT="docs/benchmarks/stage3/ingestion-rehearsal/$RUN"
WORK="data/rehearsal-ingestion/$RUN"
CLUSTER="zcj-reh-$RUN"
MEMBERS=127.0.0.1:5701,127.0.0.1:5702
mkdir -p "$OUT/logs" "$WORK"
for jar in ingestion-service indexing-service; do
    [ -f "$jar/target/$jar-1.0.0.jar" ] || { echo "Build first: ./mvnw -q package -DskipTests"; exit 1; }
done
pids=()
cleanup() { kill "${pids[@]}" 2>/dev/null || true; wait 2>/dev/null || true; }
trap cleanup EXIT

# Expected checksums: the same corpus written by the indexing tool PrepareCorpus
java -cp indexing-service/target/indexing-service-1.0.0.jar com.zcj.indexing.tools.PrepareCorpus \
    --datalake "$WORK/expected-datalake" --books "$BOOKS" --first-id "$FIRST" --corpus "$OUT/corpus.csv" > /dev/null

start_indexer() {   # id http hz
    INDEXING_MODE=cluster INDEXING_DESIGN="$DESIGN" WORKER_ID="$1" PORT="$2" HZ_PORT="$3" \
    HZ_CLUSTER_NAME="$CLUSTER" HZ_MEMBERS="$MEMBERS" ADVERTISED_URL="http://127.0.0.1:$2" \
    INDEX_SHARDS=4 SHARD_DIR="$WORK/$1/shards" EVIDENCE_DIR="$WORK/evidence" DATALAKE_PATH="$WORK/$1/datalake" \
    TASK_LEASE_SECONDS=20 OWNER_TTL_SECONDS=6 \
    java -Xmx1g -jar indexing-service/target/indexing-service-1.0.0.jar > "$OUT/logs/$1.log" 2>&1 &
    pids+=($!)
}
start_ingestion() {   # id http hz
    INGESTION_MODE=cluster WORKER_ID="$1" PORT="$2" HZ_PORT="$3" HZ_CLUSTER_NAME="$CLUSTER" HZ_MEMBERS="$MEMBERS" \
    ADVERTISED_URL="http://127.0.0.1:$2" INDEX_SHARDS=4 INGEST_REPLICAS=2 INGEST_THREADS=4 \
    INGEST_LEASE_SECONDS=15 WORKER_TTL_SECONDS=5 BOOK_SOURCE=corpus CORPUS_FIRST_ID="$FIRST" SAMPLE_DATA=sample_data \
    DATALAKE_PATH="$WORK/$1/datalake" EVIDENCE_DIR="$WORK/evidence" \
    java -Xmx512m -jar ingestion-service/target/ingestion-service-1.0.0.jar >> "$OUT/logs/$1.log" 2>&1 &
    echo $!
}
wait_http() { for _ in $(seq 1 120); do curl -sf "$1" > /dev/null && return 0; sleep 0.5; done; echo "timeout: $1"; exit 1; }
utc() { date -u +%FT%T.%3NZ 2>/dev/null || date -u +%FT%TZ; }

echo "== $RUN: indexers (design $DESIGN)"
start_indexer idx-1 7002 5701
wait_http http://127.0.0.1:7002/status
start_indexer idx-2 7012 5702
wait_http http://127.0.0.1:7012/status
echo "== ingestion workers"
P1=$(start_ingestion ing-1 7001 5711); pids+=($P1)
P2=$(start_ingestion ing-2 7011 5712); pids+=($P2)
P3=$(start_ingestion ing-3 7021 5713); pids+=($P3)
for p in 7001 7011 7021; do wait_http "http://127.0.0.1:$p/status"; done
sleep 3
WORKERS=http://127.0.0.1:7001,http://127.0.0.1:7011,http://127.0.0.1:7021

echo "== benchmark: $BOOKS books, until indexed"
deploy/ingest-tool.sh IngestBenchmark --run-id "$RUN" --cluster "$CLUSTER" --members "$MEMBERS" \
    --first-id "$FIRST" --books "$BOOKS" --workers "$WORKERS" --until indexed --timeout 600 \
    --out "docs/benchmarks/stage3/ingestion-rehearsal" --note "rehearsal one computer design $DESIGN" \
    > "$OUT/logs/benchmark.log" 2>&1 &
BENCH=$!

sleep "$FAULT_AT"
{
    echo "fault: kill -9 of ingestion worker ing-2 (process $P2, http://127.0.0.1:7011)"
    echo "killed_at_utc=$(utc)"
    curl -s http://127.0.0.1:7011/ingest/cluster/status | head -c 600; echo
} > "$OUT/fault.txt" 2>&1 || true
kill -9 "$P2" || true
sleep 6
deploy/ingest-tool.sh IngestCheck --cluster "$CLUSTER" --members "$MEMBERS" --first-id "$FIRST" --books "$BOOKS" \
    --corpus "$OUT/corpus.csv" --out "$OUT/ingest-integrity-during.csv" 2>/dev/null | grep INGEST-CHECK | tee -a "$OUT/fault.txt"
sleep $((RESTART_AFTER - 6))
echo "restarted_at_utc=$(utc)" >> "$OUT/fault.txt"
P2=$(start_ingestion ing-2 7011 5712); pids+=($P2)

wait "$BENCH" || echo "benchmark did not finish (see $OUT/logs/benchmark.log)"
grep "INGEST-BENCH\] $RUN:" "$OUT/logs/benchmark.log" | tail -1
echo "== waiting for the repair of the copies (up to 40 s)"
sleep 25
deploy/ingest-tool.sh IngestCheck --cluster "$CLUSTER" --members "$MEMBERS" --first-id "$FIRST" --books "$BOOKS" \
    --corpus "$OUT/corpus.csv" --out "$OUT/ingest-integrity-after.csv" 2>/dev/null | grep INGEST-CHECK | tee "$OUT/integrity.txt"
deploy/ingest-tool.sh IngestMatrix --workers "$WORKERS" --run "$RUN" --out "$OUT/node-task-matrix-ingestion.csv" \
    2>/dev/null | tee "$OUT/matrix.txt"
java -cp indexing-service/target/indexing-service-1.0.0.jar com.zcj.indexing.tools.NodeTaskMatrix \
    --indexers http://127.0.0.1:7002,http://127.0.0.1:7012 --out "$OUT/node-task-matrix-indexing.csv" \
    2>/dev/null | tail -4 | tee -a "$OUT/matrix.txt" || true
# Proof that the indexers never shared a folder with ingestion: where they read each document
grep -h "copied\|from http" "$OUT/logs/idx-"*.log 2>/dev/null | head -3 || true
cp "$WORK/evidence/"*.csv "$OUT/" 2>/dev/null || true
echo "== results in $OUT"
