package com.zcj.indexing.cluster;

import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.map.IMap;
import com.zcj.common.cluster.BookPublication;
import com.zcj.common.cluster.InFlightTask;
import com.zcj.common.cluster.ShardOwner;
import com.zcj.common.cluster.Shards;
import com.zcj.common.memindex.MemoryIndex;

import java.io.IOException;
import java.time.Duration;
import java.util.List;
import java.util.Optional;

/**
 * Design B: indexes the tasks of an owned shard directly into the Hazelcast in-memory index
 * ({@link MemoryIndex}). There is no local state to synchronize when a shard changes owner:
 * the index lives in the cluster, with one backup of every partition on another member.
 *
 * A book is ready for search when its {@code MemoryBook} entry points to the generation
 * just written; the task is acknowledged after that.
 */
public class MemoryIndexer implements BatchIndexer {

    private final ClusterSettings settings;
    private final ShardOwnership ownership;
    private final IndexTaskQueue queue;
    private final DocumentSource documents;
    private final MemoryIndex index;
    private final IMap<Integer, BookPublication> publishedBooks;
    private final EvidenceLog evidence;

    public MemoryIndexer(HazelcastInstance hz, ClusterSettings settings, ShardOwnership ownership,
                         IndexTaskQueue queue, DocumentSource documents) throws IOException {
        this.settings = settings;
        this.ownership = ownership;
        this.queue = queue;
        this.documents = documents;
        this.index = new MemoryIndex(hz);
        this.publishedBooks = hz.getMap(Shards.PUBLISHED_BOOKS_MAP);
        this.evidence = new EvidenceLog(settings.evidenceDir(), settings.workerId(), "B");
    }

    @Override
    public void markForSync(int shard) {
        // Nothing to do: the index of every shard is already in the cluster
    }

    @Override
    public int processBatch(int shard, Duration wait) throws Exception {
        if (ownership.owner(shard) == null) {
            return 0;
        }
        List<InFlightTask> tasks = queue.take(shard, settings.publishBatch(), wait);
        int done = 0;
        for (InFlightTask task : tasks) {
            ShardOwner me = ownership.owner(shard);
            if (me == null) {
                queue.release(task);   // lost the shard during the batch: its new owner will do it
                continue;
            }
            int bookId = task.task().bookId();
            Optional<DocumentSource.Document> doc;
            try {
                doc = documents.fetch(bookId);
            } catch (IOException e) {
                doc = Optional.empty();
            }
            if (doc.isEmpty()) {
                queue.retry(task, "document not available on " + settings.workerId());
                continue;
            }
            MemoryIndex.IndexedBook result;
            try {
                result = index.write(bookId, doc.get().header(), doc.get().body(),
                        task.task().taskId(), settings.workerId());
            } catch (RuntimeException e) {
                queue.retry(task, "in-memory indexing failed: " + e);
                continue;
            }
            publishedBooks.put(bookId, new BookPublication(bookId, shard, result.generation(),
                    task.task().taskId(), settings.workerId(), result.committedAt(), result.publishedAt()));
            evidence.acknowledged(task, shard, result.committedAt(), result.publishedAt(),
                    result.generation(), me.epoch());
            queue.acknowledge(task);
            done++;
        }
        if (done > 0) {
            System.out.printf("[INDEXING] %s indexed %d books of shard %d into the in-memory index%n",
                    settings.workerId(), done, shard);
        }
        return done;
    }
}
