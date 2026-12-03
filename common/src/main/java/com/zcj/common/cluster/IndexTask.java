package com.zcj.common.cluster;

import java.io.Serializable;
import java.util.UUID;

/**
 * Indexing task of one book, put in the queue of its shard ({@link Shards#taskQueue}) by
 * ingestion once the document is completely stored and readable by any indexer.
 *
 * @param taskId     unique id, used as evidence in the node-by-task matrix
 * @param bookId     book to index
 * @param attempt    1 for the first delivery, increased on every retry
 * @param enqueuedAt epoch milliseconds when ingestion confirmed the document
 * @param origin     worker that enqueued it (the ingesting node)
 */
public record IndexTask(String taskId, int bookId, int attempt, long enqueuedAt, String origin)
        implements Serializable {

    public static IndexTask create(int bookId, String origin) {
        return new IndexTask(UUID.randomUUID().toString(), bookId, 1, System.currentTimeMillis(), origin);
    }

    public IndexTask nextAttempt() {
        return new IndexTask(taskId, bookId, attempt + 1, enqueuedAt, origin);
    }
}
