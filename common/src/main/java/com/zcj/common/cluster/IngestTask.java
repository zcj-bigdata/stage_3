package com.zcj.common.cluster;

import java.io.Serializable;
import java.util.UUID;

/**
 * Ingestion (crawling) task of one book, put in {@link Ingest#TASK_QUEUE} by whoever asks for
 * the book (the submit endpoint of any ingestion worker, or a benchmark tool). Any ingestion
 * worker can take it.
 *
 * @param taskId     unique id, used as evidence in the node-by-task matrix
 * @param bookId     book to download and store
 * @param attempt    1 for the first delivery, increased on every retry
 * @param enqueuedAt epoch milliseconds when the task was submitted
 * @param origin     who submitted it (a worker id, or {@code benchmark:<run>})
 */
public record IngestTask(String taskId, int bookId, int attempt, long enqueuedAt, String origin)
        implements Serializable {

    public static IngestTask create(int bookId, String origin) {
        return new IngestTask(UUID.randomUUID().toString(), bookId, 1, System.currentTimeMillis(), origin);
    }

    public IngestTask nextAttempt() {
        return new IngestTask(taskId, bookId, attempt + 1, enqueuedAt, origin);
    }
}
