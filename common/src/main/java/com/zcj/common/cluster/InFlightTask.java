package com.zcj.common.cluster;

import java.io.Serializable;

/**
 * A task taken from a queue and not acknowledged yet ({@link Shards#IN_FLIGHT_MAP}). It is
 * stored in the same Hazelcast transaction as the poll, so a task is always either in its
 * queue or in this map. If {@code deadline} passes without an acknowledgement (the worker
 * died, or is too slow), any indexer moves it back to its queue.
 */
public record InFlightTask(IndexTask task, int shard, String worker, long takenAt, long deadline)
        implements Serializable {
}
