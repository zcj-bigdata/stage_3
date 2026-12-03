package com.zcj.indexing.cluster;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Threads of an indexer in cluster mode:
 * <ul>
 *   <li>heartbeat (every TTL/3): announces the worker and renews its shard leases;</li>
 *   <li>reaper (every 5 s): moves expired in-flight tasks back to their queues, so the work
 *       of a failed indexer is taken over by whoever owns the shard next;</li>
 *   <li>work loop: rebalances shards between batches, synchronizes newly acquired shards and
 *       processes one batch of every owned shard in turn.</li>
 * </ul>
 * The work loop is single-threaded on purpose: each shard has one writer, and the
 * parallelism of indexing comes from the number of indexers (one shard each at least).
 */
public class IndexingWorker implements AutoCloseable {

    private static final Duration POLL_WAIT = Duration.ofMillis(200);

    private final ClusterSettings settings;
    private final ShardOwnership ownership;
    private final IndexTaskQueue queue;
    private final BatchIndexer indexer;
    private final ScheduledExecutorService timers = Executors.newScheduledThreadPool(2, r -> {
        Thread t = new Thread(r, "indexing-timers");
        t.setDaemon(true);
        return t;
    });
    private final AtomicBoolean running = new AtomicBoolean(false);
    private final AtomicLong acknowledged = new AtomicLong();
    private Thread loop;

    public IndexingWorker(ClusterSettings settings, ShardOwnership ownership, IndexTaskQueue queue,
                          BatchIndexer indexer) {
        this.settings = settings;
        this.ownership = ownership;
        this.queue = queue;
        this.indexer = indexer;
    }

    public void start() {
        running.set(true);
        long beat = Math.max(500, settings.ownerTtl().toMillis() / 3);
        timers.scheduleAtFixedRate(guard("heartbeat", ownership::heartbeat), 0, beat, TimeUnit.MILLISECONDS);
        timers.scheduleAtFixedRate(guard("reaper", queue::requeueExpired), 5, 5, TimeUnit.SECONDS);
        loop = new Thread(this::run, "indexing-loop");
        loop.start();
    }

    private void run() {
        while (running.get()) {
            try {
                ownership.releaseExtra();
                for (int shard : ownership.acquireFree()) {
                    indexer.markForSync(shard);
                }
                List<Integer> shards = ownership.ownedShards();
                int done = 0;
                for (int shard : shards) {
                    done += indexer.processBatch(shard, shards.size() == 1 ? POLL_WAIT.multipliedBy(5) : POLL_WAIT);
                }
                acknowledged.addAndGet(done);
                if (shards.isEmpty()) {
                    Thread.sleep(POLL_WAIT.toMillis() * 5);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            } catch (Exception e) {
                System.out.printf("[INDEXING] work loop error: %s%n", e);
                sleepQuietly(1000);
            }
        }
    }

    public long acknowledged() {
        return acknowledged.get();
    }

    private static Runnable guard(String name, Runnable task) {
        return () -> {
            try {
                task.run();
            } catch (RuntimeException e) {
                System.out.printf("[INDEXING] %s error: %s%n", name, e);
            }
        };
    }

    private static void sleepQuietly(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /**
     * Stops without releasing anything, as a killed process would: its shards stay owned
     * until their TTL expires and its in-flight tasks until their deadline. Used by tests.
     */
    public void halt() throws InterruptedException {
        running.set(false);
        timers.shutdownNow();
        if (loop != null) {
            loop.interrupt();
            loop.join(30_000);
        }
    }

    /** Clean stop: finishes the current batch and releases the shards immediately. */
    @Override
    public void close() throws InterruptedException {
        running.set(false);
        if (loop != null) {
            loop.join(30_000);
        }
        timers.shutdownNow();
        ownership.releaseAll();
    }
}
