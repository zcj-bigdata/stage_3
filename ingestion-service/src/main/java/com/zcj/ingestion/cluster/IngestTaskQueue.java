package com.zcj.ingestion.cluster;

import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.map.IMap;
import com.hazelcast.transaction.TransactionContext;
import com.hazelcast.transaction.TransactionOptions;
import com.hazelcast.transaction.TransactionalMap;
import com.hazelcast.transaction.TransactionalQueue;
import com.zcj.common.cluster.Ingest;
import com.zcj.common.cluster.IngestInFlight;
import com.zcj.common.cluster.IngestTask;

import java.time.Duration;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.TimeUnit;

/**
 * The ingestion task queue on Hazelcast (the same pattern as the indexing queues):
 *
 * <ul>
 *   <li><b>submit</b>: one pending task per book. {@code ingest-requested.putIfAbsent(book)}
 *       decides who enqueues it, so asking twice for the same book does not download it twice.
 *       A book already confirmed in {@code ingest-documents} is not enqueued again
 *       unless {@code force}.</li>
 *   <li><b>take</b>: poll + in-flight record with a deadline, in one transaction: a task is
 *       always either in the queue or in flight, never lost and never held by two workers.</li>
 *   <li><b>acknowledge</b>: only after the document is confirmed and its indexing task is
 *       enqueued.</li>
 *   <li><b>retry / expiry</b>: back to the queue with {@code attempt + 1} (one transaction);
 *       after {@code maxAttempts} the task goes to {@code ingest-dead-letter}.</li>
 * </ul>
 * Delivery is at least once; repeating a task is safe (storing a book again writes the same
 * bytes, and indexing it again replaces it).
 */
public class IngestTaskQueue {

    /**
     * Timeout of the take/move transactions. A worker killed while it is polling leaves the
     * polled task reserved by its open transaction; Hazelcast gives it back to the queue when
     * this timeout expires (seen in the rehearsal with 30 s: one task waited 30 s). A take
     * lasts at most the poll wait (1 s), so 10 s is safe and bounds that delay.
     */
    static final int TX_TIMEOUT_SECONDS = 10;

    /** Result of a submit: the task enqueued, or why nothing was enqueued. */
    public record Submitted(int bookId, String status, String taskId) {
    }

    private final HazelcastInstance hz;
    private final String worker;
    private final Duration lease;
    private final int maxAttempts;
    private final IMap<String, IngestInFlight> inFlight;
    private final IMap<Integer, String> deadLetter;
    private final IMap<Integer, String> requested;

    public IngestTaskQueue(HazelcastInstance hz, String worker, Duration lease, int maxAttempts) {
        this.hz = hz;
        this.worker = worker;
        this.lease = lease;
        this.maxAttempts = maxAttempts;
        this.inFlight = hz.getMap(Ingest.IN_FLIGHT_MAP);
        this.deadLetter = hz.getMap(Ingest.DEAD_LETTER_MAP);
        this.requested = hz.getMap(Ingest.REQUESTED_MAP);
    }

    private TransactionContext begin() {
        TransactionContext tx = hz.newTransactionContext(new TransactionOptions()
                .setTransactionType(TransactionOptions.TransactionType.TWO_PHASE)
                .setTimeout(TX_TIMEOUT_SECONDS, TimeUnit.SECONDS));
        tx.beginTransaction();
        return tx;
    }

    public Submitted submit(int bookId, String origin, boolean force) {
        if (!force && hz.getMap(Ingest.DOCUMENTS_MAP).containsKey(bookId)) {
            return new Submitted(bookId, "already_available", null);
        }
        IngestTask task = IngestTask.create(bookId, origin);
        String pending = requested.putIfAbsent(bookId, task.taskId());
        if (pending != null) {
            return new Submitted(bookId, "already_queued", pending);
        }
        deadLetter.remove(bookId);
        hz.<IngestTask>getQueue(Ingest.TASK_QUEUE).offer(task);
        return new Submitted(bookId, "queued", task.taskId());
    }

    public Optional<IngestInFlight> take(Duration wait) throws InterruptedException {
        TransactionContext tx = begin();
        try {
            TransactionalQueue<IngestTask> queue = tx.getQueue(Ingest.TASK_QUEUE);
            TransactionalMap<String, IngestInFlight> flying = tx.getMap(Ingest.IN_FLIGHT_MAP);
            IngestTask task = queue.poll(wait.toMillis(), TimeUnit.MILLISECONDS);
            if (task == null) {
                tx.commitTransaction();
                return Optional.empty();
            }
            long now = System.currentTimeMillis();
            IngestInFlight record = new IngestInFlight(task, worker, now, now + lease.toMillis());
            flying.put(task.taskId(), record);
            tx.commitTransaction();
            return Optional.of(record);
        } catch (InterruptedException | RuntimeException e) {
            tx.rollbackTransaction();
            throw e;
        }
    }

    /** The document is confirmed and its indexing task enqueued: forget the task. */
    public void acknowledge(IngestInFlight task) {
        inFlight.remove(task.task().taskId());
        requested.remove(task.task().bookId(), task.task().taskId());
    }

    /** Permanent failure (the book does not exist, or has no Gutenberg markers). */
    public void fail(IngestInFlight task, String reason) {
        deadLetter.put(task.task().bookId(), "task " + task.task().taskId() + ", attempt "
                + task.task().attempt() + ", " + worker + ": " + reason);
        inFlight.remove(task.task().taskId());
        requested.remove(task.task().bookId(), task.task().taskId());
    }

    /** Transient failure: deliver again later, or dead-letter after too many attempts. */
    public void retry(IngestInFlight task, String reason) {
        if (task.task().attempt() >= maxAttempts) {
            fail(task, "gave up after " + task.task().attempt() + " attempts: " + reason);
            return;
        }
        move(task);
    }

    /** Removes the in-flight record and puts the next attempt back in the queue, atomically. */
    private boolean move(IngestInFlight record) {
        TransactionContext tx = begin();
        try {
            TransactionalMap<String, IngestInFlight> flying = tx.getMap(Ingest.IN_FLIGHT_MAP);
            // Only if nobody moved it already (another worker expiring it, for instance)
            if (!flying.remove(record.task().taskId(), record)) {
                tx.rollbackTransaction();
                return false;
            }
            tx.<IngestTask>getQueue(Ingest.TASK_QUEUE).offer(record.task().nextAttempt());
            tx.commitTransaction();
            return true;
        } catch (RuntimeException e) {
            tx.rollbackTransaction();
            throw e;
        }
    }

    /** Moves tasks whose deadline passed (their worker died or hangs) back to the queue. */
    public int requeueExpired() {
        long now = System.currentTimeMillis();
        int moved = 0;
        for (Map.Entry<String, IngestInFlight> entry : inFlight.entrySet()) {
            IngestInFlight record = entry.getValue();
            if (record.deadline() < now) {
                if (record.task().attempt() >= maxAttempts) {
                    if (inFlight.remove(entry.getKey(), record)) {
                        fail(record, "lease expired on " + record.worker() + " after the last attempt");
                    }
                } else if (move(record)) {
                    moved++;
                    System.out.printf("[INGESTION] task %s (book %d) expired on %s, requeued%n",
                            record.task().taskId(), record.task().bookId(), record.worker());
                }
            }
        }
        return moved;
    }

    public int queued() {
        return hz.getQueue(Ingest.TASK_QUEUE).size();
    }

    public int inFlight() {
        return inFlight.size();
    }

    public int deadLetters() {
        return deadLetter.size();
    }
}
