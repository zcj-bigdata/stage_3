# Stage 3 — Indexing measurements, freshness and integrity

Owner: Zayra Penya Juan. Tools in `indexing-service/src/main/java/com/zcj/indexing/tools`,
run with `deploy/tool.sh <Tool> ...` after `./mvnw -q package -DskipTests`.

Step-by-step procedure for the lab day: [lab-runbook-indexing.md](lab-runbook-indexing.md).

## Question

For the tested workload, how do design A (versioned shard copies) and design B (in-memory
index) compare in indexing throughput, time until an update is visible to search, resource
use, and behaviour when an indexing node is lost?

## Workload (identical in paired runs)

- **Corpus**: `PrepareCorpus` writes N copies of the five sample books (ids
  `first-id .. first-id+N-1`, copy `i` = sample `i mod 5`) with a unique marker word in
  each body. `corpus-<first-id>.csv` records, per book, tokens, distinct terms (= postings)
  and the sha256 of the body: the expected content.
- **Tokenizer and shards**: the Stage 2 tokenizer; `INDEX_SHARDS=4` in every run.
- **Submission**: all N tasks are submitted at once by `IndexBenchmark`; the indexers
  consume them as fast as they can (closed system, maximum throughput).
- **Freshness probes**: the marker query of a sample of books (`--freshness-sample`) must
  return exactly that book; design A on the search replicas (Stage 2 contract
  `results[].book_id`), design B through the in-memory index (`memory`) and the search
  replicas when they exist.
- **New ids per run**: every run uses ids never indexed in that cluster (another
  `--first-id`) or a freshly started cluster, so each book is a new update.

## Measurements (all times on the benchmark computer's clock)

| Measure | Definition | File |
|---------|-----------|------|
| Completed documents/s | books whose publication was observed / (last observation − first submission) | `summary.csv` |
| Postings/s | distinct terms of the completed books / same interval (same unit in both designs) | `summary.csv` |
| Latency per book | observed publication − submission (p50, p95, max) | `books.csv` |
| Freshness | first correct answer of a backend − observed publication (mean, p95, max) | `freshness.csv` |
| Resource use | CPU (fraction of host and cores) and heap of each indexer, every second | `resources.csv` |
| Placement (B) | partitions, primary and backup entries and memory cost per member | `curl /index/placement` |

Completion point: design A, the manifest points to a shard version that contains the book;
design B, the book entry points to the new generation. The publication is observed through
an entry event of `index-published-books` received by the benchmark (Hazelcast client).

## Local rehearsal (one computer)

Before the lab, the whole procedure can be rehearsed on one computer with two indexer
processes (process scaling, not the evaluated deployment):

```bash
./mvnw -q package -DskipTests
deploy/rehearsal.sh A 100          # design A, no fault
deploy/rehearsal.sh B 100          # design B, no fault
deploy/rehearsal.sh A 200 kill     # worker-1 killed (kill -9) 4 s into the run
deploy/rehearsal.sh B 200 kill
```

Results in `data/rehearsal/<run-id>/` (not versioned): benchmark CSVs, integrity report,
logs of both indexers, `takeover-events.txt` and `fault.txt`.

## Configurations

| Configuration | Indexers (computers) | Purpose |
|---------------|----------------------|---------|
| baseline | 1 indexer, 1 computer (with 1 more Hazelcast member) | matched baseline |
| 2n | 2 indexers on 2 computers | required minimum |
| 3n | 3 indexers on 3 computers | scaling |
| 4n | 4 indexers on 4 computers (shards = 4) | scaling |

Report computers and processes separately; if a configuration only adds processes on the
same computers, it is process scaling. Recommended: 3 repetitions of each configuration and
design (`--run-id <design>-<config>-r<k>`), one discarded warm-up run per configuration, and
N = 200 books (enough for several batches per shard).

## Example: one paired run (2 indexers)

```bash
# once per run, on a computer that writes into the datalake the indexers read
deploy/tool.sh PrepareCorpus --datalake /shared/datalake --books 200 --first-id 100000 \
    --corpus docs/benchmarks/stage3/corpus-100000.csv

# design A
deploy/tool.sh IndexBenchmark --run-id A-2n-r1 --design A \
    --corpus docs/benchmarks/stage3/corpus-100000.csv \
    --members 10.0.0.11,10.0.0.12 \
    --indexers http://10.0.0.11:7002,http://10.0.0.12:7002 \
    --backends "http://10.0.0.21:7003/search?q={q}&limit=5,http://10.0.0.22:7003/search?q={q}&limit=5" \
    --freshness-sample 20 --out docs/benchmarks/stage3

# design B (other cluster, new ids)
deploy/tool.sh PrepareCorpus --datalake /shared/datalake --books 200 --first-id 110000 \
    --corpus docs/benchmarks/stage3/corpus-110000.csv
deploy/tool.sh IndexBenchmark --run-id B-2n-r1 --design B \
    --corpus docs/benchmarks/stage3/corpus-110000.csv \
    --members 10.0.0.11,10.0.0.12 --indexers http://10.0.0.11:7002,http://10.0.0.12:7002 \
    --backends memory --freshness-sample 20 --out docs/benchmarks/stage3
```

Each run writes `docs/benchmarks/stage3/<run-id>/{summary,books,freshness,resources}.csv`
and `run.txt` (members, indexers, backends, host, Java); every run also appends a line to
`docs/benchmarks/stage3/summary.csv`, which is the side-by-side table of the report.

## Fault tests of indexing (with the group's fault scenarios)

1. Healthy baseline: start the benchmark (larger N, e.g. 1000, so it lasts minutes).
2. While it runs, stop one indexer computer (process kill or network cable) and write
   down the time, the host and its shards (`/index/cluster/status` of the others).
3. Expected behaviour: its shard leases expire after `OWNER_TTL_SECONDS`, the others take
   the shards (log `acquired shard`), its in-flight tasks return to the queues after
   `TASK_LEASE_SECONDS`; design A downloads or rebuilds the shard copies, design B serves
   the lost partitions from the backups.
4. Integrity during the fault and after recovery:

```bash
deploy/tool.sh IntegrityCheck --design A --corpus docs/benchmarks/stage3/corpus-100000.csv \
    --expected docs/benchmarks/stage3/A-fault1-r1/books.csv --members 10.0.0.12 \
    --out docs/benchmarks/stage3/A-fault1-r1/integrity-during.csv
# ... restore the node ...
deploy/tool.sh IntegrityCheck ... --out docs/benchmarks/stage3/A-fault1-r1/integrity-after.csv
```

`INACCESSIBLE` (A: no node can serve a shard snapshot right now) is temporary
inaccessibility; `MISSING` (acknowledged but absent) is data loss; `QUEUED` / `IN_FLIGHT`
are unacknowledged tasks that will be retried or resumed; `LOST_TASK` is a task recorded
nowhere. The exit code is 2 when any book is lost, duplicated or wrong.

Declared limits (to label anything beyond them as a limit test): one Hazelcast backup
tolerates the loss of one member at a time; losing two members together can lose
coordination entries and, in design B, index partitions.

## Notes on comparability

- Same corpus size, shards, batch size (`PUBLISH_BATCH`), JVM heap and computers in paired
  runs; the benchmark runs on a computer that is not an indexer.
- Network use per node is not measured by the tools: record it with the OS (`nettop` on
  macOS, `sar -n DEV 1` on Linux) during the runs if it is part of the comparison.
- Design A freshness includes the download by every search replica; design B freshness
  has no copy step. That difference is the design decision being compared.
