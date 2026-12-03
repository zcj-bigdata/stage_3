package com.zcj.indexing.cluster;

import com.zcj.common.cluster.InFlightTask;
import com.zcj.common.cluster.IndexTask;

import java.time.Duration;
import java.util.List;

/**
 * Where an indexer gets its work. Delivery is at least once: a task stays recorded
 * (in its queue or in flight) until it is acknowledged, which happens only after the
 * update is published. Repeating a task is safe because re-indexing a book replaces it.
 */
public interface IndexTaskQueue {

    /** Puts a task in the queue of its shard. Called by ingestion once the document is stored. */
    void submit(IndexTask task);

    /**
     * Takes up to {@code max} tasks of one shard, waiting at most {@code wait} for the first.
     * Each returned task is recorded as in flight, with a deadline, atomically with the take.
     */
    List<InFlightTask> take(int shard, int max, Duration wait) throws InterruptedException;

    /** The update is published: forget the task. */
    void acknowledge(InFlightTask task);

    /** Transient failure: deliver the task again later, or dead-letter it after too many attempts. */
    void retry(InFlightTask task, String reason);

    /** Gives the task back without counting an attempt (e.g. this worker lost the shard). */
    void release(InFlightTask task);

    /** Moves tasks whose deadline passed back to their queues. Returns how many were moved. */
    int requeueExpired();

    int queued(int shard);

    int inFlight();
}
