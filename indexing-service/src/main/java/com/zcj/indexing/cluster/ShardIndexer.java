package com.zcj.indexing.cluster;

import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.map.IMap;
import com.hazelcast.multimap.MultiMap;
import com.zcj.common.RecordFile;
import com.zcj.common.cluster.BookPublication;
import com.zcj.common.cluster.InFlightTask;
import com.zcj.common.cluster.ShardOwner;
import com.zcj.common.cluster.ShardVersion;
import com.zcj.common.cluster.Shards;
import com.zcj.common.cluster.SnapshotFiles;
import com.zcj.indexing.BookIndexer;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;

/**
 * Indexes the tasks of the shards owned by this worker and publishes each update
 * (design A: complete, versioned copies of every shard).
 *
 * Life of a batch of one shard:
 * <ol>
 *   <li>take up to {@code PUBLISH_BATCH} tasks (recorded in flight atomically);</li>
 *   <li>make sure the local copy is the version in the manifest (download or rebuild it
 *       otherwise);</li>
 *   <li>index the books and record version {@code v+1} and the owner epoch in one SQLite
 *       transaction;</li>
 *   <li>write the snapshot and publish it in the manifest with a compare-and-set against
 *       version {@code v}: it fails if any other indexer published in between, or if a
 *       newer owner exists, and then nothing is acknowledged;</li>
 *   <li>only after the manifest points to the new version: record the books as published
 *       and acknowledge the tasks.</li>
 * </ol>
 * An update is therefore ready for search exactly when the manifest entry of its shard
 * reaches the version that contains it.
 */
public class ShardIndexer {

    private static final String EVIDENCE_HEADER =
            "task_id,book_id,shard,attempt,worker,origin,enqueued_at,taken_at,committed_at,published_at,version,epoch";

    private final ClusterSettings settings;
    private final ShardStore store;
    private final ShardOwnership ownership;
    private final IndexTaskQueue queue;
    private final DocumentSource documents;
    private final IMap<Integer, ShardVersion> manifest;
    private final IMap<Integer, BookPublication> publishedBooks;
    private final MultiMap<String, String> holders;
    private final Path evidence;
    /** Shards whose local copy must be synchronized before the next batch. */
    private final Set<Integer> needsSync = java.util.concurrent.ConcurrentHashMap.newKeySet();

    public ShardIndexer(HazelcastInstance hz, ClusterSettings settings, ShardStore store,
                        ShardOwnership ownership, IndexTaskQueue queue, DocumentSource documents)
            throws IOException {
        this.settings = settings;
        this.store = store;
        this.ownership = ownership;
        this.queue = queue;
        this.documents = documents;
        this.manifest = hz.getMap(Shards.MANIFEST_MAP);
        this.publishedBooks = hz.getMap(Shards.PUBLISHED_BOOKS_MAP);
        this.holders = hz.getMultiMap(Shards.SNAPSHOT_HOLDERS_MAP);
        Files.createDirectories(settings.evidenceDir());
        this.evidence = settings.evidenceDir().resolve(settings.workerId() + "-index-tasks.csv");
        if (!Files.exists(evidence)) {
            RecordFile.append(evidence, EVIDENCE_HEADER);
        }
    }

    public void markForSync(int shard) {
        needsSync.add(shard);
    }

    // ------------------------------------------------------------------ batches

    /** Processes one batch of a shard. Returns the number of tasks acknowledged. */
    public int processBatch(int shard, Duration wait) throws Exception {
        ShardOwner me = ownership.owner(shard);
        if (me == null) {
            return 0;
        }
        if (needsSync.contains(shard)) {
            sync(shard, me);
        }
        List<InFlightTask> tasks = queue.take(shard, settings.publishBatch(), wait);
        if (tasks.isEmpty()) {
            return 0;
        }

        // Read the documents before opening the transaction; a missing one is retried later
        List<InFlightTask> ready = new ArrayList<>();
        List<DocumentSource.Document> docs = new ArrayList<>();
        for (InFlightTask task : tasks) {
            Optional<DocumentSource.Document> doc;
            try {
                doc = documents.fetch(task.task().bookId());
            } catch (IOException e) {
                doc = Optional.empty();
            }
            if (doc.isPresent()) {
                ready.add(task);
                docs.add(doc.get());
            } else {
                queue.retry(task, "document not available on " + settings.workerId());
            }
        }
        if (ready.isEmpty()) {
            return 0;
        }

        ShardVersion base = manifest.get(shard);
        if (!matches(store.state(shard), base)) {
            sync(shard, me);
            base = manifest.get(shard);
        }
        long nextVersion = (base == null ? 0 : base.version()) + 1;

        long committedAt;
        Path snapshot;
        int books;
        long postings;
        try (Connection conn = store.open(shard)) {
            conn.setAutoCommit(false);
            try {
                for (DocumentSource.Document doc : docs) {
                    BookIndexer.indexPartsInTransaction(conn, doc.bookId(), doc.header(), doc.body(), doc.location());
                }
                ShardStore.setState(conn, nextVersion, me.epoch());
                conn.commit();
            } catch (SQLException | RuntimeException e) {
                conn.rollback();
                for (InFlightTask task : ready) {
                    queue.retry(task, "indexing failed: " + e.getMessage());
                }
                return 0;
            } finally {
                conn.setAutoCommit(true);
            }
            committedAt = System.currentTimeMillis();
            snapshot = store.snapshot(conn, shard, nextVersion);
            books = (int) ShardStore.count(conn, "SELECT COUNT(*) FROM books");
            postings = ShardStore.count(conn, "SELECT COUNT(*) FROM postings");
        }

        ShardVersion next = new ShardVersion(shard, nextVersion, me.epoch(), settings.workerId(),
                snapshotUrl(shard, nextVersion), SnapshotFiles.sha256(snapshot), Files.size(snapshot),
                books, postings, System.currentTimeMillis());
        if (!publish(base, next, me)) {
            // Someone else published, or this worker is no longer the owner: the local copy
            // is not the published state. Nothing is acknowledged; the tasks go back.
            needsSync.add(shard);
            for (InFlightTask task : ready) {
                queue.release(task);
            }
            System.out.printf("[INDEXING] %s could not publish shard %d v%d (epoch %d); tasks released%n",
                    settings.workerId(), shard, nextVersion, me.epoch());
            return 0;
        }

        holders.put(Shards.holderKey(shard, nextVersion), settings.advertisedUrl());
        holders.remove(Shards.holderKey(shard, nextVersion - ShardStore.KEEP_SNAPSHOTS));
        long publishedAt = next.publishedAt();
        for (InFlightTask task : ready) {
            publishedBooks.put(task.task().bookId(), new BookPublication(task.task().bookId(), shard,
                    nextVersion, task.task().taskId(), settings.workerId(), committedAt, publishedAt));
            queue.acknowledge(task);
            RecordFile.append(evidence, String.join(",",
                    task.task().taskId(), Integer.toString(task.task().bookId()), Integer.toString(shard),
                    Integer.toString(task.task().attempt()), settings.workerId(), task.task().origin(),
                    Long.toString(task.task().enqueuedAt()), Long.toString(task.takenAt()),
                    Long.toString(committedAt), Long.toString(publishedAt),
                    Long.toString(nextVersion), Long.toString(me.epoch())));
        }
        System.out.printf("[INDEXING] %s published shard %d v%d (epoch %d): %d books in batch, %d in shard%n",
                settings.workerId(), shard, nextVersion, me.epoch(), ready.size(), books);
        return ready.size();
    }

    /**
     * Compare-and-set of the manifest entry. Accepted only if the entry is still
     * {@code base} (nobody published in between) and no newer owner epoch published it.
     */
    private boolean publish(ShardVersion base, ShardVersion next, ShardOwner me) {
        if (!me.equals(ownership.owner(next.shard()))) {
            return false;
        }
        if (base == null) {
            return manifest.putIfAbsent(next.shard(), next) == null;
        }
        return next.supersedes(base) && manifest.replace(next.shard(), base, next);
    }

    private String snapshotUrl(int shard, long version) {
        return settings.advertisedUrl() + "/index/snapshots/" + shard + "/" + version;
    }

    static boolean matches(ShardStore.LocalState local, ShardVersion published) {
        if (published == null) {
            return local.version() == 0;
        }
        return local.version() == published.version() && local.epoch() == published.epoch();
    }

    // ------------------------------------------------------------------ synchronization

    /**
     * Brings the local copy of a shard to the version in the manifest, without copying
     * files by hand: (1) nothing to do if it already matches; (2) download the snapshot
     * from any holder (the previous owner or a search replica) and check its checksum;
     * (3) if no holder answers, rebuild the shard from the documents of its published books.
     * If the manifest has no entry (cluster restarted from scratch) and a local copy exists,
     * that copy is published again under the new epoch.
     */
    public void sync(int shard, ShardOwner me) throws Exception {
        ShardVersion published = manifest.get(shard);
        ShardStore.LocalState local = store.state(shard);
        if (matches(local, published)) {
            needsSync.remove(shard);
            return;
        }
        if (published == null) {
            republishLocal(shard, me, local);
            needsSync.remove(shard);
            return;
        }
        if (download(published)) {
            System.out.printf("[INDEXING] %s synchronized shard %d to v%d by download%n",
                    settings.workerId(), shard, published.version());
        } else {
            rebuild(published, me);
        }
        needsSync.remove(shard);
    }

    private boolean download(ShardVersion published) throws IOException {
        Set<String> sources = new LinkedHashSet<>();
        sources.add(published.url());
        for (String holder : holders.get(Shards.holderKey(published.shard(), published.version()))) {
            sources.add(holder + "/index/snapshots/" + published.shard() + "/" + published.version());
        }
        Path target = store.snapshotFile(published.shard(), published.version());
        for (String url : sources) {
            try {
                SnapshotFiles.download(url, published.sha256(), target, Duration.ofSeconds(60));
                store.install(published.shard(), target);
                holders.put(Shards.holderKey(published.shard(), published.version()), settings.advertisedUrl());
                return true;
            } catch (IOException e) {
                System.out.printf("[INDEXING] snapshot %s unavailable: %s%n", url, e.getMessage());
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return false;
            }
        }
        return false;
    }

    /**
     * No node can serve the published snapshot: rebuild the shard from the documents of
     * the books published in it, then publish the result as a new version under this
     * owner's epoch, so search replicas can download it again.
     */
    private void rebuild(ShardVersion published, ShardOwner me) throws Exception {
        List<Integer> bookIds = publishedBooks.values().stream()
                .filter(p -> p.shard() == published.shard())
                .map(BookPublication::bookId)
                .sorted()
                .toList();
        store.reset(published.shard());
        try (Connection conn = store.open(published.shard())) {
            conn.setAutoCommit(false);
            for (int bookId : bookIds) {
                DocumentSource.Document doc = documents.fetch(bookId).orElseThrow(() ->
                        new IOException("cannot rebuild shard " + published.shard()
                                + ": document of book " + bookId + " unavailable"));
                BookIndexer.indexPartsInTransaction(conn, bookId, doc.header(), doc.body(), doc.location());
            }
            ShardStore.setState(conn, published.version(), published.epoch());
            conn.commit();
            conn.setAutoCommit(true);
        }
        System.out.printf("[INDEXING] %s rebuilt shard %d (%d books) from the documents%n",
                settings.workerId(), published.shard(), bookIds.size());
        republishLocal(published.shard(), me, store.state(published.shard()));
    }

    /** Publishes the current local copy as the next version under this owner's epoch. */
    private void republishLocal(int shard, ShardOwner me, ShardStore.LocalState local) throws Exception {
        if (local.version() == 0 && !Files.exists(store.workingFile(shard))) {
            return;   // nothing local and nothing published: an empty shard
        }
        ShardVersion base = manifest.get(shard);
        long nextVersion = Math.max(local.version(), base == null ? 0 : base.version()) + 1;
        Path snapshot;
        int books;
        long postings;
        try (Connection conn = store.open(shard)) {
            conn.setAutoCommit(false);
            ShardStore.setState(conn, nextVersion, me.epoch());
            conn.commit();
            conn.setAutoCommit(true);
            snapshot = store.snapshot(conn, shard, nextVersion);
            books = (int) ShardStore.count(conn, "SELECT COUNT(*) FROM books");
            postings = ShardStore.count(conn, "SELECT COUNT(*) FROM postings");
        }
        ShardVersion next = new ShardVersion(shard, nextVersion, me.epoch(), settings.workerId(),
                snapshotUrl(shard, nextVersion), SnapshotFiles.sha256(snapshot), Files.size(snapshot),
                books, postings, System.currentTimeMillis());
        if (publish(base, next, me)) {
            holders.put(Shards.holderKey(shard, nextVersion), settings.advertisedUrl());
            System.out.printf("[INDEXING] %s republished shard %d as v%d (%d books)%n",
                    settings.workerId(), shard, nextVersion, books);
        } else {
            needsSync.add(shard);
        }
    }

    public Path snapshotPath(int shard, long version) {
        return store.snapshotFile(shard, version);
    }

    public ShardStore store() {
        return store;
    }
}
