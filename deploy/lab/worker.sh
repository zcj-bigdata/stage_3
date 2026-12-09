#!/usr/bin/env bash
# Interchangeable workers: starts on THIS computer the roles it is assigned, with the same
# deployed software and only configuration (no source changes). Each role is a process with
# its own log in data/lab/; stop them all with Ctrl+C.
#   deploy/lab/worker.sh <ip-of-this-computer> ingest,index,search
#   deploy/lab/worker.sh 10.0.0.12 ingest          # the same computer, another assignment
# Roles: ingest = deploy/lab/ingestion.sh, index = deploy/lab/indexer.sh,
#        search = deploy/lab/search.sh (needs the search-cluster code of Claudia).
set -euo pipefail
cd "$(dirname "$0")/../.."
IP="${1:?ip address of this computer}"
ROLES="${2:?roles: comma-separated subset of ingest,index,search}"
HOST="$(hostname -s)"
mkdir -p data/lab
pids=()
trap 'kill "${pids[@]}" 2>/dev/null; wait' INT TERM EXIT
for role in ${ROLES//,/ }; do
    case "$role" in
        index)  deploy/lab/indexer.sh "$IP" "idx-$HOST" > "data/lab/idx-$HOST.out" 2>&1 & pids+=($!) ;;
        ingest) deploy/lab/ingestion.sh "$IP" "ing-$HOST" > "data/lab/ing-$HOST.out" 2>&1 & pids+=($!) ;;
        search) deploy/lab/search.sh "$IP" "search-$HOST" > "data/lab/search-$HOST.out" 2>&1 & pids+=($!) ;;
        *) echo "unknown role: $role"; exit 1 ;;
    esac
    echo "== started role $role (pid $!)"
    # the first data member (the indexer) should be up before the lite members join
    [ "$role" = index ] && sleep 8
done
echo "== $(date -u +%FT%TZ) worker $HOST ($IP): roles $ROLES. Ctrl+C stops every role."
wait
