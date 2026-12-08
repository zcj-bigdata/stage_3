package com.zcj.search;

import java.util.Map;

/**
 * Where a search replica reads the published index from. The HTTP API is the same for
 * every backend; only the index location and the readiness rule change:
 *
 * <ul>
 *   <li>{@link LocalBackend}: one SQLite datamart on the local disk (Stage 2).</li>
 *   <li>{@link com.zcj.search.cluster.ShardReplica} (design A): a downloaded, versioned copy
 *       of every shard of the index.</li>
 *   <li>{@link com.zcj.search.cluster.MemoryBackend} (design B): the distributed in-memory
 *       index of the Hazelcast cluster.</li>
 * </ul>
 */
public interface SearchBackend extends AutoCloseable {

    /** Results of one search and the index state they were computed from (evidence). */
    record Outcome(SearchRepository.Page page, String indexState) {
    }

    /**
     * Whether this replica can serve the required index state. A replica that is not ready
     * answers 503 and is taken out of the routing pool by the gateway.
     */
    record Readiness(boolean ready, String reason, Map<String, Object> details) {
    }

    Outcome search(SearchQuery query) throws Exception;

    SearchRepository.Book findBook(int bookId) throws Exception;

    Map<String, Object> filterValues() throws Exception;

    Readiness readiness();

    /** Short name of the backend, used in the evidence (local, A or B). */
    String design();

    @Override
    default void close() throws Exception {
    }
}
