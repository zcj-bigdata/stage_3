# Stage 3 — Distributed ingestion (crawling) and task coordination

Owner: Javier Fernández Muñoz. Code: `ingestion-service` (packages `com.zcj.ingestion.cluster`
and `com.zcj.ingestion.tools`), shared records in `common/.../cluster` (`Ingest`, `IngestTask`,
`IngestInFlight`, `DocumentRecord`, `DocumentReplicas`). The indexing side is in
[indexing.md](indexing.md) and the search side in [search.md](search.md).

## Overview

```text
 anyone (submit endpoint of any worker, benchmark tool)
        │ ingest-requested.putIfAbsent(book)      one pending task per book
        ▼
 IQueue ingest-tasks ──► ingestion worker (any computer, INGESTION_MODE=cluster, lite member)
                          1. take task + in-flight record with a deadline   (one Hazelcast transaction)
                          2. download the book, store it locally            (body, then header; fsync + atomic rename)
                          3. PUT /documents/{id} to INGEST_REPLICAS-1 other   ──► other worker verifies both
                             live workers (rendezvous hashing)                    sha256 and stores the copy
                          4. ingest-documents[book] = DocumentRecord        ◄── COMPLETION POINT (confirmed)
                             (sha256 of header and body, holders)
                          5. IQueue index-tasks-<book mod shards>.offer(IndexTask)   ──► indexers (Zayra)
                          6. evidence line, acknowledge (remove in-flight)
                                                                  indexer: DocumentSource.cluster(hz, datalake)
                                                                  local copy, or GET <holder>/documents/{id}/...
                                                                  verified with the record's sha256, then cached
```

Every structure lives in the same Hazelcast cluster as the indexers and the search replicas
(`HazelcastConfigs`, one synchronous backup by default):

| Structure | Key → value | Purpose |
|-----------|-------------|---------|
| `ingest-tasks` (IQueue) | `IngestTask` | Books waiting to be downloaded |
| `ingest-in-flight` (IMap) | taskId → `IngestInFlight` | Tasks taken and not acknowledged; deadline for takeover |
| `ingest-requested` (IMap) | bookId → taskId | One pending task per book (no duplicate downloads) |
| `ingest-documents` (IMap) | bookId → `DocumentRecord` | **Confirmed documents**: checksums, who downloaded it, which nodes hold a copy |
| `ingest-workers` (IMap, TTL) | workerId → URL | Live ingestion workers (heartbeat every TTL/3) |
| `ingest-dead-letter` (IMap) | bookId → reason | Books that do not exist / are invalid, or failed `INGEST_MAX_ATTEMPTS` times |

## How workers claim work, avoid duplicates, report completion and resume

- **Claim.** A worker polls `ingest-tasks` and writes the in-flight record in the **same
  transaction**: a task is always either queued or in flight, and only one worker holds it.
- **No duplicate downloads.** `submit` enqueues a book only if `ingest-requested.putIfAbsent`
  succeeds and the book is not confirmed yet (`already_queued` / `already_available`).
- **Completion.** A document is confirmed when `ingest-documents[book]` is written: at that
  moment it is on disk (fsync + atomic rename) and verified by checksum on `INGEST_REPLICAS`
  nodes. Only **after** that the indexing task is enqueued, so an indexer never receives a
  task for a document that is not stored (the contract of indexing.md). Then the task is
  acknowledged.
- **Retries.** An unreachable source or a failed replica → the task goes back to the queue
  with `attempt + 1`; a book that does not exist or has no Gutenberg markers → dead letter at
  once; after `INGEST_MAX_ATTEMPTS` → dead letter.
- **Resume after a failure.** Every worker runs a reaper every 5 s: tasks whose deadline
  (`INGEST_LEASE_SECONDS`) passed are moved back to the queue (transaction) and any worker
  takes them. If the dead worker had already confirmed the document, the repeated delivery
  finds the record, only enqueues the indexing task again (re-indexing is idempotent) and
  acknowledges it (`already_confirmed` in the evidence).
- A task that a worker was **polling** when it died stays reserved by its open Hazelcast
  transaction until the transaction timeout. The rehearsal showed one book waiting 30 s with
  Hazelcast's default; the timeout is now 10 s (`IngestTaskQueue.TX_TIMEOUT_SECONDS`).

## Document placement, durability and access from any node

- Each document is stored on `INGEST_REPLICAS` (2) **different workers**, chosen by
  rendezvous hashing over the live workers: copies are spread evenly and a book always
  prefers the same nodes. The receiver verifies both sha256 before storing.
- If fewer workers are alive than `INGEST_REPLICAS`, the document is confirmed with every
  live worker (marked `degraded` in the evidence).
- **Repair.** Every 10 s, for each confirmed document with fewer live copies than required,
  its first live holder copies it to another live worker and updates the record with a
  compare-and-set. After the loss of a worker the replication is restored automatically
  (rehearsal: `UNDER_REPLICATED` during the fault → `OK=150` after).
- **A worker that never ingested a book** (a new or replacement indexer) reads it with
  `DocumentReplicas.fetch`: local copy if its checksums match, otherwise a copy from any
  holder (live ones first), verified and cached in its own datalake. No folder is shared and
  no file is copied by hand: in the rehearsal every process had its own empty datalake, and
  each indexer ended with exactly the books of its shards (76 and 74), downloaded over HTTP.
- The indexers use it through `DocumentSource.cluster(hz, datalake)` (the only change in the
  indexing service: `ClusterIndexingApp.main`). Books without a `DocumentRecord` are still
  read from the local datalake, so the controlled corpus of `PrepareCorpus` keeps working.

## Interchangeable workers

The same jars run every role; only configuration changes:

```bash
deploy/lab/worker.sh <ip> ingest,index,search   # this computer runs the three roles
deploy/lab/worker.sh <ip> ingest                # the same computer, only ingestion
```

`ingest` = `deploy/lab/ingestion.sh`, `index` = `deploy/lab/indexer.sh` (Zayra),
`search` = `deploy/lab/search.sh` (Claudia). Evidence of each role is written to
`data/lab/evidence/`: `<worker>-ingest-tasks.csv` (this part), `<worker>-index-tasks.csv`,
`<worker>-search-requests.csv`. `IngestMatrix` gives the ingestion column of the node-by-task
matrix (task id, book and node of every executed ingestion), `NodeTaskMatrix` the indexing
column and the search evidence the search column.

## Endpoints (`INGESTION_MODE=cluster`, port 7001)

| Route | Public | Purpose |
|-------|--------|---------|
| `POST /ingest/cluster/submit/{book_id}` | no | enqueue one book (any worker) |
| `POST /ingest/cluster/submit?from=A&to=B` | no | enqueue a range |
| `GET /ingest/cluster/status` | no | worker, member, live workers, queue, in flight, dead letters, confirmed documents, counters, CPU/heap |
| `GET /ingest/cluster/documents/{book_id}` | no | the `DocumentRecord` (checksums, holders) |
| `GET /ingest/evidence` | no | CSV of the tasks executed by this worker |
| `PUT /documents/{book_id}` | no | internal: store a replica sent by another worker |
| `GET /documents/{book_id}/header`, `/body` | no | internal: serve a copy (indexers, repair) |
| `POST /ingest/{id}`, `GET /ingest/status/{id}`, `GET /ingest/list` | no | Stage 2 API, local to the worker |

None of them is exposed by the public gateway (only `/api/search...`).

## Configuration (`IngestionClusterSettings`)

`WORKER_ID`, `PORT` (7001), `ADVERTISED_URL`, `HZ_CLUSTER_NAME`, `HZ_MEMBERS` (the indexers),
`HZ_PORT`, `HZ_PUBLIC_ADDRESS`, `INGEST_LITE_MEMBER` (true), `INDEX_SHARDS` (same as the
indexers), `INGEST_THREADS` (4), `INGEST_REPLICAS` (2), `INGEST_LEASE_SECONDS` (60),
`INGEST_MAX_ATTEMPTS` (5), `WORKER_TTL_SECONDS` (10), `DATALAKE_PATH`, `EVIDENCE_DIR`, and the
book source: `BOOK_SOURCE=corpus` (controlled corpus, offline and deterministic, with
`CORPUS_FIRST_ID`) or Gutenberg (`GUTENBERG_URL`). The corpus source produces exactly the
documents of `PrepareCorpus` (same sha256 as `corpus.csv`), so ingestion can be checked
against the indexing corpus.

Ingestion workers are **lite members**: they hold no partition, so adding or losing one
never moves coordination data; the queues and maps live on the indexers (data members) with
one backup. The cluster needs at least one data member running.

## What the cluster still depends on

- **Hazelcast data members** (the indexers): one backup tolerates the loss of one member at
  a time. Losing two data members at once can lose queue entries or records (same declared
  limit as indexing). Losing every data member stops ingestion.
- **Documents**: with `INGEST_REPLICAS=2`, losing two holders of a book at the same time
  makes it unavailable until one comes back (its datalake is on disk); a disk lost on both is
  permanent loss. This is a limit test, not a supported failure.
- **Source**: with `BOOK_SOURCE=gutenberg`, the lab needs internet; the corpus source does not.

## Measurement tools (`deploy/ingest-tool.sh`)

| Tool | What it does | Output |
|------|--------------|--------|
| `IngestBenchmark` | submits N books (ids never ingested) and waits until they are confirmed (`--until confirmed`) or also published by the indexers (`--until indexed`); samples every worker once per second | `ingestion-books.csv` (per book: task, submission, confirmation, who downloaded it, holders, sha256, publication), `ingestion-summary.csv` (docs/s with the completion point, latency mean/p95/max, pipeline docs/s and latency, books per worker), `ingestion-resources.csv` |
| `IngestCheck` | integrity of a range of books: confirmed?, every copy downloaded and checked against the record (and the corpus sha256), live copies, indexed? | one row per book: `OK`, `UNDER_REPLICATED`, `UNAVAILABLE`, `CORRUPT`, `DEAD_LETTER`, `MISSING` |
| `IngestMatrix` | ingestion column of the node-by-task matrix from `GET /ingest/evidence` of every worker | `node-task-matrix-ingestion.csv` + tasks per node |

## Tests

- Ordinary build: `IngestionClusterUnitTest` (replica placement spread and never on the
  sender, document records, the corpus source).
- `IngestionClusterTest` (tag `cluster`, ~20 s): one data member + three ingestion workers
  in one JVM: 30 books downloaded once, each stored on two different workers with the same
  checksums, confirmed and handed to indexing (one task per book, in the queue of its
  shard); a node without the files reads a book from a holder; duplicate submits rejected;
  a worker crashes in the middle of 60 more books → all 90 confirmed, nothing dead-lettered
  or left in flight, and the copies are repaired on the two survivors.
  `./mvnw test -pl ingestion-service -am -Dgroups=cluster -Dtest.excludedGroups=none`

## Local rehearsal (one computer: process scaling, not the evaluated deployment)

`deploy/rehearsal-ingestion.sh A|B [books]`: 2 indexers + 3 ingestion workers, each with its
own empty datalake; 150 books with `--until indexed`; `kill -9` of one ingestion worker at
t ≈ 3 s, restarted 20–25 s later; integrity checked during the fault and after recovery.
Container with 4 vCPU, 15 GB, Ubuntu 24.04, Java 21 (all 5 JVMs on the same 4 CPUs).
Files in [`docs/benchmarks/stage3/ingestion-rehearsal`](../benchmarks/stage3/ingestion-rehearsal).

| | Design A run `ING-A-20261209-010643` | Design B run `ING-B-20261209-010755` |
|---|---|---|
| Confirmed before the kill | 91 books in 2.8 s (32 docs/s) | 87 books in 2.9 s (30 docs/s) |
| All 150 confirmed | 20.4 s (7.4 docs/s overall) | 23.2 s (6.5 docs/s overall) |
| All 150 published by the indexers | 20.8 s | 23.3 s |
| Books downloaded per worker (ing-1 / ing-2 killed / ing-3) | 58 / 35 / 57 | 61 / 32 / 57 |
| Integrity during the fault | 75 OK, 72 under-replicated, 3 missing (in flight on the dead worker) | 89 OK, 57 under-replicated, 4 missing |
| Integrity after recovery | **150 OK** (2 valid copies each, all checksums = corpus), 150 indexed | **150 OK**, 150 indexed |
| Dead letters / lost books | 0 / 0 | 0 / 0 |
| Indexing tasks per indexer | 76 / 74 | 76 / 74 |

The overall rate is dominated by the fault: the books held by the killed worker wait for
their lease (15 s in the rehearsal) and the reaper (5 s). Without a fault the rate is the one
before the kill. In the lab, `INGEST_LEASE_SECONDS` trades recovery time against repeated
work (a lease shorter than one download would repeat tasks).

## Lab procedure

1. `deploy/lab/cluster.env` (same file on every computer) with the ingestion block
   (`INGEST_REPLICAS`, `INGEST_THREADS`, `INGEST_FIRST_ID`, `BOOK_SOURCE`). Open ports **7001**
   (HTTP of ingestion) and **5711** (Hazelcast of ingestion) between the computers.
2. Indexers first (`deploy/lab/indexer.sh <ip>`), then on at least **two computers**
   `deploy/lab/ingestion.sh <ip>` (or `deploy/lab/worker.sh <ip> ingest,index`).
3. Benchmark computer, per run (`ING-<n>n-r<k>`, a new `--first-id` per run, e.g. `200000 + 1000*k`):
   ```bash
   . deploy/lab/cluster.env
   RUN=ING-2n-r1
   WORKERS=http://10.0.0.11:7001,http://10.0.0.12:7001
   deploy/ingest-tool.sh IngestBenchmark --run-id $RUN --cluster $CLUSTER --members $MEMBERS \
       --first-id 201000 --books 200 --workers $WORKERS --until indexed --out docs/benchmarks/stage3
   deploy/ingest-tool.sh IngestCheck --cluster $CLUSTER --members $MEMBERS --first-id 201000 --books 200 \
       --out docs/benchmarks/stage3/$RUN/ingest-integrity.csv
   deploy/ingest-tool.sh IngestMatrix --workers $WORKERS --run $RUN \
       --out docs/benchmarks/stage3/$RUN/node-task-matrix-ingestion.csv
   ```
   The controlled corpus served by the workers starts at `INGEST_FIRST_ID`: book ids must be
   ≥ it. To compare checksums with a corpus file, prepare it with `PrepareCorpus
   --first-id <INGEST_FIRST_ID> ...` and pass `--corpus` to `IngestCheck`.
4. Fault runs (`ING-fault1-r<k>`): start the benchmark with 1000 books, `kill -9` the java
   process of one ingestion worker after 10–15 s (write time, host and its last status in
   `fault.txt`), `IngestCheck` during the fault, restart it, `IngestCheck` after the benchmark.
   Expected: no book lost, `UNDER_REPLICATED` during the fault, `OK` after the repair.
   Two ingestion workers lost at once with `INGEST_REPLICAS=2` is a **limit test**.
5. For the video (ingestion part, ~60 s): `GET /ingest/cluster/status` of two workers
   (live workers, queue), a benchmark finishing, `IngestMatrix` with tasks on each computer,
   the `kill -9`, `expired on ... requeued` / `repaired book` in the logs of the survivors,
   and `IngestCheck` after recovery (`OK=...`).
