package com.zcj.indexing.cluster;

import java.time.Duration;

/**
 * Processes the tasks of one shard owned by this worker. Design A publishes versioned
 * shard copies ({@link ShardIndexer}); design B writes into the Hazelcast in-memory index
 * ({@link MemoryIndexer}). Both use the same queues, ownership, retries and evidence, so
 * the two designs differ only in where the index lives and how updates become visible.
 */
public interface BatchIndexer {

    /** Processes one batch of the shard. Returns the number of tasks acknowledged. */
    int processBatch(int shard, Duration wait) throws Exception;

    /** The shard was just acquired: prepare its state before the next batch. */
    void markForSync(int shard);
}
