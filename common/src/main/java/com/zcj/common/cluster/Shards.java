package com.zcj.common.cluster;

/**
 * Partitioning of the inverted index by book (Stage 3, design A).
 *
 * Book {@code b} belongs to shard {@code b mod n}. Every shard is a complete SQLite
 * datamart (tables {@code books} and {@code postings}) that contains only its books, so a
 * search must query every shard and merge the results. Partitioning by book (and not by
 * term) keeps the update of one book inside one shard, written by one indexer.
 *
 * The names of the Hazelcast structures that form the contract between ingestion,
 * indexing and search are fixed here so that every service uses the same ones.
 */
public final class Shards {

    /** Queue of indexing tasks of one shard: {@code index-tasks-<shard>}. */
    public static final String TASK_QUEUE_PREFIX = "index-tasks-";
    /** taskId -> {@link InFlightTask}: tasks taken by an indexer and not acknowledged yet. */
    public static final String IN_FLIGHT_MAP = "index-in-flight";
    /** bookId -> reason: tasks that failed permanently or too many times. */
    public static final String DEAD_LETTER_MAP = "index-dead-letter";
    /** shard -> {@link ShardOwner}, with a TTL renewed by the owner. */
    public static final String OWNERS_MAP = "index-shard-owners";
    /** shard -> last epoch handed out for that shard (never decreases). */
    public static final String EPOCHS_MAP = "index-shard-epochs";
    /** workerId -> advertised URL, with a TTL: indexers that are alive. */
    public static final String WORKERS_MAP = "index-workers";
    /** shard -> {@link ShardVersion}: the published (searchable) version of every shard. */
    public static final String MANIFEST_MAP = "index-manifest";
    /** bookId -> {@link BookPublication}: when each book became searchable, and in which version. */
    public static final String PUBLISHED_BOOKS_MAP = "index-published-books";
    /** "shard:version" -> set of URLs that can serve that snapshot (indexers and search replicas). */
    public static final String SNAPSHOT_HOLDERS_MAP = "index-snapshot-holders";

    private Shards() {
    }

    public static int shardOf(int bookId, int shardCount) {
        if (shardCount <= 0) {
            throw new IllegalArgumentException("shardCount must be positive");
        }
        return Math.floorMod(bookId, shardCount);
    }

    public static String taskQueue(int shard) {
        return TASK_QUEUE_PREFIX + shard;
    }

    public static String holderKey(int shard, long version) {
        return shard + ":" + version;
    }
}
