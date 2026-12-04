#!/usr/bin/env bash
# Prepares the controlled corpus of cluster.env on THIS computer. Run it once on every
# indexer and on the benchmark computer: the corpus is deterministic, so every computer gets
# exactly the same documents without copying files.
#   deploy/lab/corpus.sh
set -euo pipefail
cd "$(dirname "$0")/../.."
. deploy/lab/cluster.env
CORPUS="docs/benchmarks/stage3/corpus-${CORPUS_FIRST_ID}-${CORPUS_BOOKS}.csv"
rm -rf "$DATALAKE_PATH"
java -cp indexing-service/target/indexing-service-1.0.0.jar com.zcj.indexing.tools.PrepareCorpus \
    --datalake "$DATALAKE_PATH" --books "$CORPUS_BOOKS" --first-id "$CORPUS_FIRST_ID" --corpus "$CORPUS"
echo "== corpus file: $CORPUS (sha256 of the corpus file, must be equal on every computer):"
shasum -a 256 "$CORPUS" 2>/dev/null || sha256sum "$CORPUS"
