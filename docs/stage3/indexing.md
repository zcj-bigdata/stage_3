# Stage 3 — Indexing and index publication

Owner: Zayra Penya Juan. Status: design A implemented (`indexing-service`, package
`com.zcj.indexing.cluster`); design B (Hazelcast in-memory index) pending.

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
deploy/design-a/run-indexer.sh worker-1 7002 5701 &
deploy/design-a/run-indexer.sh worker-2 7012 5702 &
curl -s localhost:7002/index/cluster/status | python3 -m json.tool
```

Several processes on one computer only show the mechanism: the evaluated deployment
needs at least two physical computers per service and design.

## Tests

- Ordinary build: `ShardVersionTest` (manifest rules), `ShardStoreTest` (version committed
  with the books, snapshot, install on another node, rollback, retention).
- Cluster test (two Hazelcast members, a crash and a takeover, about one minute):
  `./mvnw test -pl indexing-service -am -Dgroups=cluster -Dtest.excludedGroups=none`

## Evidence

Every acknowledged task is appended to `EVIDENCE_DIR/<worker>-index-tasks.csv`:
`task_id, book_id, shard, attempt, worker, origin, enqueued_at, taken_at, committed_at,
published_at, version, epoch`. These rows are the indexing column of the node-by-task
matrix and the input of the freshness measurement (`published_at` → first correct search).
