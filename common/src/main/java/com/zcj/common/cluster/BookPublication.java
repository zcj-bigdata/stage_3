package com.zcj.common.cluster;

import java.io.Serializable;

/**
 * When a book became searchable ({@link Shards#PUBLISHED_BOOKS_MAP}). Used to measure index
 * freshness: the time from {@code committedAt} (the book is committed in the shard of its
 * indexer) or {@code publishedAt} (the manifest points to a version that contains it) until
 * a search backend returns it.
 *
 * @param bookId      book
 * @param shard       shard of the book
 * @param version     first shard version that contains the book (in its current state)
 * @param taskId      indexing task that produced it
 * @param worker      indexer that indexed it
 * @param committedAt epoch milliseconds of the local commit
 * @param publishedAt epoch milliseconds of the manifest update
 */
public record BookPublication(
        int bookId,
        int shard,
        long version,
        String taskId,
        String worker,
        long committedAt,
        long publishedAt
) implements Serializable {
}
