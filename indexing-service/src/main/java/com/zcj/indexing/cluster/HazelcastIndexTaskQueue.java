package com.zcj.indexing.cluster;

import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.map.IMap;
import com.hazelcast.transaction.TransactionContext;
import com.hazelcast.transaction.TransactionOptions;
import com.hazelcast.transaction.TransactionalMap;
import com.hazelcast.transaction.TransactionalQueue;
import com.zcj.common.cluster.InFlightTask;
import com.zcj.common.cluster.IndexTask;
import com.zcj.common.cluster.Shards;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * {@link IndexTaskQueue} on Hazelcast: one {@code IQueue} per shard and one map of tasks in
 * flight. Every move of a task between the two (take, retry, release, expiry) is a
 * Hazelcast transaction, so a crash between the two operations can neither lose nor
 * duplicate a recorded task.
 */
public class HazelcastIndexTaskQueue implements IndexTaskQueue {

    private final HazelcastInstance hz;
    private final int shardCount;
    private final String worker;
    private final Duration lease;
    private final int maxAttempts;
    private final IMap<String, InFlightTask> inFlight;
    private final IMap<Integer, String> deadLetter;

    public HazelcastIndexTaskQueue(HazelcastInstance hz, int shardCount, String worker,
                                   Duration lease, int maxAttempts) {
        this.hz = hz;
        this.shardCount = shardCount;
        this.worker = worker;
        this.lease = lease;
        this.maxAttempts = maxAttempts;
        this.inFlight = hz.getMap(Shards.IN_FLIGHT_MAP);
        this.deadLetter = hz.getMap(Shards.DEAD_LETTER_MAP);
    }

    private TransactionContext begin() {
        TransactionContext tx = hz.newTransactionContext(new TransactionOptions()
                .setTransactionType(TransactionOptions.TransactionType.TWO_PHASE)
                .setTimeout(30, TimeUnit.SECONDS));
        tx.beginTransaction();
        return tx;
    }

    @Override
    public void submit(IndexTask task) {
        hz.<IndexTask>getQueue(Shards.taskQueue(Shards.shardOf(task.bookId(), shardCount))).offer(task);
    }

    @Override
    public List<InFlightTask> take(int shard, int max, Duration wait) throws InterruptedException {
        List<InFlightTask> taken = new ArrayList<>();
        TransactionContext tx = begin();
        try {
            TransactionalQueue<IndexTask> queue = tx.getQueue(Shards.taskQueue(shard));
            TransactionalMap<String, InFlightTask> flying = tx.getMap(Shards.IN_FLIGHT_MAP);
            IndexTask task = queue.poll(wait.toMillis(), TimeUnit.MILLISECONDS);
            while (task != null) {
                long now = System.currentTimeMillis();
                InFlightTask record = new InFlightTask(task, shard, worker, now, now + lease.toMillis());
                flying.put(task.taskId(), record);
                taken.add(record);
                task = taken.size() < max ? queue.poll() : null;
            }
            tx.commitTransaction();
            return taken;
        } catch (InterruptedException | RuntimeException e) {
            tx.rollbackTransaction();
            throw e;
        }
    }

    @Override
    public void acknowledge(InFlightTask task) {
        inFlight.remove(task.task().taskId());
    }

    @Override
    public void retry(InFlightTask task, String reason) {
        if (task.task().attempt() >= maxAttempts) {
            deadLetter.put(task.task().bookId(), "task " + task.task().taskId() + ", attempt "
                    + task.task().attempt() + ": " + reason);
            inFlight.remove(task.task().taskId());
            return;
        }
        move(task, task.task().nextAttempt());
    }

    @Override
    public void release(InFlightTask task) {
        move(task, task.task());
    }

    /** Removes the in-flight record and puts {@code next} back in its queue, atomically. */
    private boolean move(InFlightTask record, IndexTask next) {
        TransactionContext tx = begin();
        try {
            TransactionalMap<String, InFlightTask> flying = tx.getMap(Shards.IN_FLIGHT_MAP);
            // Only if nobody moved it already (another worker expiring it, for instance)
            if (!flying.remove(record.task().taskId(), record)) {
                tx.rollbackTransaction();
                return false;
            }
            TransactionalQueue<IndexTask> queue = tx.getQueue(Shards.taskQueue(record.shard()));
            queue.offer(next);
            tx.commitTransaction();
            return true;
        } catch (RuntimeException e) {
            tx.rollbackTransaction();
            throw e;
        }
    }

    @Override
    public int requeueExpired() {
        long now = System.currentTimeMillis();
        int moved = 0;
        for (Map.Entry<String, InFlightTask> entry : inFlight.entrySet()) {
            InFlightTask record = entry.getValue();
            if (record.deadline() < now && move(record, record.task().nextAttempt())) {
                moved++;
                System.out.printf("[INDEXING] task %s (book %d) expired on %s, requeued%n",
                        record.task().taskId(), record.task().bookId(), record.worker());
            }
        }
        return moved;
    }

    @Override
    public int queued(int shard) {
        return hz.getQueue(Shards.taskQueue(shard)).size();
    }

    @Override
    public int inFlight() {
        return inFlight.size();
    }
}
