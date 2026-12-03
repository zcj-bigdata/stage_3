# Stage 3 — Indexing and index publication

Owner: Zayra Penya Juan. Status: design A and design B implemented (`indexing-service`,
package `com.zcj.indexing.cluster`; design B index in `common/.../memindex`). The design
is chosen per deployment with `INDEXING_DESIGN=A|B`; both use the same task queues,
shard ownership, retries and evidence, so the comparison only changes where the index
lives and how an update becomes visible.

## Design A: complete, versioned copies of every shard

```text
 ingestion (any worker)                indexers (≥ 2 nodes)                    search replicas (≥ 2 nodes)
 ──────────────────────                ─────────────────────                   ───────────────────────────
 document stored and readable  ──►  IQueue index-tasks-<shard>  ──►  indexer that owns <shard>
                                                                     1. take tasks (+ in-flight record, one tx)
                                                                     2. sync local copy with the manifest
                                                                     3. index batch + version v+1 (one SQLite tx)
                                                                     4. VACUUM INTO snapshot, sha256
                                                                     5. CAS manifest[shard]: v → v+1   ──►  IMap index-manifest
                                                                     6. ack tasks, record published books        │
                                                                                                                 ▼
                                                              GET /index/snapshots/{shard}/{v}  ◄──  download, check sha256,
                                                                                                     load, become ready
```

All coordination state lives in Hazelcast (open-source edition, one synchronous backup):

| Structure | Key → value | Purpose |
|-----------|-------------|---------|
| `index-tasks-<s>` (IQueue) | `IndexTask` | Pending indexing tasks of shard `s` |
| `index-in-flight` (IMap) | taskId → `InFlightTask` | Tasks taken and not acknowledged; deadline for takeover |
| `index-dead-letter` (IMap) | bookId → reason | Tasks that failed `INDEX_MAX_ATTEMPTS` times |
| `index-shard-owners` (IMap, TTL) | shard → `ShardOwner` | Current owner of each shard, renewed every TTL/3 |
| `index-shard-epochs` (IMap) | shard → epoch | Increasing ownership epoch (fencing) |
| `index-workers` (IMap, TTL) | workerId → URL | Live indexers, used to balance shards |
| `index-manifest` (IMap) | shard → `ShardVersion` | **Published version of each shard: what search must load** |
| `index-published-books` (IMap) | bookId → `BookPublication` | When each book became searchable (freshness) |
| `index-snapshot-holders` (MultiMap) | "shard:version" → URL | Nodes that can serve a snapshot |

The records are in `common/src/main/java/com/zcj/common/cluster`, so every service uses the same names and types.

### Which updates each indexer owns

Book `b` belongs to shard `b mod INDEX_SHARDS`. Each shard has exactly one owner at a time
(`index-shard-owners`, a lease with TTL `OWNER_TTL_SECONDS`), and each live indexer owns
about `ceil(shards / live indexers)` shards. An indexer only takes tasks from the queues
of its shards, so every update of a shard is written by a single indexer.

### Retries

- Taking a task and recording it in flight is one Hazelcast transaction: a task is always
  either queued or in flight.
- A task is acknowledged only after its update is published. If the indexer dies, the
  deadline (`TASK_LEASE_SECONDS`) expires and any indexer moves the task back to its queue.
- A missing document or a failed SQLite transaction is retried with `attempt + 1`; after
  `INDEX_MAX_ATTEMPTS` attempts it goes to `index-dead-letter`.
- Repeating a task is safe: re-indexing a book replaces its rows.

### When an update is ready for search

When `index-manifest[shard]` points to a version that contains it. The manifest is changed
with a compare-and-set from the version the indexer started from (`replace(shard, v, v+1)`):
it fails if another indexer published in between, and `ShardVersion.supersedes` rejects a
version from an older epoch, so a slow previous owner can never overwrite a newer owner.
When the CAS fails, nothing is acknowledged and the tasks go back to the queue.

### Takeover of a shard

A new owner (new epoch) brings its local copy to the manifest version without manual copies:

1. if its copy already matches (`version` and `epoch` in `index_state`), nothing to do;
2. otherwise it downloads the snapshot from the previous owner or from any search replica
   listed in `index-snapshot-holders`, and checks its sha256;
3. if no node can serve it, it rebuilds the shard from the documents of the books in
   `index-published-books`, and publishes the result as a new version.

### What the cluster still depends on

- **Hazelcast**: one synchronous backup per structure tolerates the loss of one member at a
  time. Losing two members at once (before backups are re-created) can lose coordination
  entries; losing the whole cluster loses the manifest (each indexer then republishes its
  local copy, but tasks in queues are lost). This is a declared limit for the fault tests.
- **Document storage** (ingestion): rebuilding a shard needs the documents.
- **Snapshot holders**: a search replica that starts after every holder of the current
  version failed must wait for the next publication (or for the rebuild).

## Design B: a distributed in-memory index (Hazelcast)

```text
 indexer that owns the shard of book b               Hazelcast members (RAM, 1 backup each)
 ───────────────────────────────────────             ──────────────────────────────────────
 1. write postings (term, b, g+1) ──── putAll ─────► index-b-postings   partitioned by TERM
 2. put books[b] = MemoryBook(gen g+1)  ── PUBLISH ─► index-b-books      partitioned by book
 3. removeAll postings of b with gen < g+1
 4. ack the task

 search (any node): for every query term
   submitToKeyOwner(TermLookupTask(term), term) ──► runs on the member that owns the term,
                                                    returns occurrences per (book, generation)
   intersect terms (AND), getAll(books), keep the published generation, filter, rank, page
```

| Structure | Key → value | Partitioned by |
|-----------|-------------|----------------|
| `index-b-postings` | `PostingKey(term, bookId, generation)` → `"pos,pos,..."` | term (`PartitionAware`) |
| `index-b-books` | bookId → `MemoryBook` (metadata, published generation) | book |
| executor `index-b-executor` | `TermLookupTask`, `PlacementTask` | runs on the data's owner |

Hash indexes on `__key.term` (lookups) and `__key.bookId` (removal of old generations).

### When an update is ready for search

When `index-b-books[b]` points to the new generation. That single `put` is the
publication: a query counts, for each book, only the postings of the generation in its
entry, so it sees the previous version of the book or the new one, never a mix, even
while the postings of the new generation are being written. Re-indexing is idempotent:
an interrupted attempt is repeated with the same generation and overwritten.

### Where the data is

- `GET /index/locate/{term}`: partition of a term and the member that owns it.
- `GET /index/placement`: partitions owned by each member and, per member, primary and
  backup entries of the postings and books, their memory cost and the JVM heap in use.
  The backup entries are the cost of the data replica (equal to the primary ones with one
  backup). `cluster_safe` is true when every backup is in sync.
- `GET /index/memory/search?q=...`: reference query; `lookups` lists, for every term, the
  member that executed it, its partition and its time (evidence of distributed execution).

### Takeover and failures

No local state: a new shard owner just starts consuming the queue. When a member is lost,
Hazelcast promotes the backups of its partitions on the surviving members; with one
backup, the loss of one member loses no index entry, and two members lost at once
(before re-replication) can lose the partitions whose primary and backup were on both.
That is the declared limit of design B, to be shown as a limit test.

### Differences to measure against design A

| | Design A (shard copies) | Design B (in-memory) |
|---|---|---|
| Query | local SQLite on each search replica | remote lookups on the term owners |
| Memory | full copy per search replica (disk) | postings + 1 backup in RAM, spread over members |
| Visibility | after snapshot + download by each replica | immediately after the book entry `put` |
| Failure of an indexer | download or rebuild the shard copy | nothing to rebuild (backups) |

## Contract for ingestion (Javi)

When a document is completely stored and readable by every indexer, enqueue its task:

```java
// with the Hazelcast instance of the worker that ingested the book
new HazelcastIndexTaskQueue(hz, shardCount, workerId, lease, maxAttempts)
        .submit(IndexTask.create(bookId, workerId));
// equivalent: hz.getQueue(Shards.taskQueue(Shards.shardOf(bookId, shardCount))).offer(IndexTask.create(...))
```

`INDEX_SHARDS` must be the same on every node. How documents are shared is ingestion's
decision; the indexer reads them through `DocumentSource` (today: a datalake folder visible
from the node; a new implementation is the only change needed for HTTP or replication).

## Contract for search (Claudia)

Design B: call `new MemoryIndex(hz).search(q, author, language, year, offset, limit, timeout)`
from any member (or client) of the cluster; the result includes `lookups` with the member
of every term. A search replica of design B is ready when it is a member of the cluster
and `PartitionService.isClusterSafe()` (or at least all partitions have an owner).

Design A:

- Read `index-manifest` (one `ShardVersion` per shard).
- For each shard, download `ShardVersion.url` (or any URL in `index-snapshot-holders`
  under `"shard:version"` + `/index/snapshots/{shard}/{version}`) with
  `SnapshotFiles.download(url, sha256, target, timeout)`, which checks the checksum and
  renames atomically.
- A search replica is **ready** when it has loaded, for every shard in the manifest, a
  version ≥ the manifest's. It then registers itself as a holder:
  `holders.put("shard:version", itsUrl)` (and must serve `GET /index/snapshots/...`).
- A query runs on every shard and merges the results (books are disjoint between shards).

## Running indexers (development, one machine)

```bash
./mvnw -q package -DskipTests
deploy/run-indexer.sh worker-1 7002 5701 &
deploy/run-indexer.sh worker-2 7012 5702 &
curl -s localhost:7002/index/cluster/status | python3 -m json.tool

# design B: the same script with INDEXING_DESIGN=B
INDEXING_DESIGN=B deploy/run-indexer.sh worker-1 7002 5701 &
curl -s localhost:7002/index/placement | python3 -m json.tool
curl -s "localhost:7002/index/memory/search?q=darcy" | python3 -m json.tool
```

Several processes on one computer only show the mechanism: the evaluated deployment
needs at least two physical computers per service and design.

## Tests

- Ordinary build: `ShardVersionTest` (manifest rules), `ShardStoreTest` (version committed
  with the books, snapshot, install on another node, rollback, retention).
- Ordinary build, design B: `MemoryIndexTest` (generations, AND, filters, ranking, pagination).
- Cluster tests (two Hazelcast members, a crash and a takeover; about two minutes):
  `ClusterIndexingTest` (design A) and `MemoryIndexClusterTest` (design B):
  `./mvnw test -pl indexing-service -am -Dgroups=cluster -Dtest.excludedGroups=none`

## Measurements

Benchmark, freshness and integrity tools: [indexing-measurements.md](indexing-measurements.md).

## Evidence

Every acknowledged task is appended to `EVIDENCE_DIR/<worker>-index-tasks.csv`:
`task_id, book_id, shard, attempt, worker, origin, enqueued_at, taken_at, committed_at,
published_at, version, epoch, design` (version: shard version in A, book generation in B). These rows are the indexing column of the node-by-task
matrix and the input of the freshness measurement (`published_at` → first correct search).
