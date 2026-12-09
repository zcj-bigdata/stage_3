package com.zcj.ingestion.cluster;

import com.hazelcast.core.Hazelcast;
import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.map.IMap;
import com.zcj.common.Datalake;
import com.zcj.common.GutenbergBook;
import com.zcj.common.cluster.DocumentRecord;
import com.zcj.common.cluster.DocumentReplicas;
import com.zcj.common.cluster.HazelcastConfigs;
import com.zcj.common.cluster.Ingest;
import com.zcj.common.cluster.IndexTask;
import com.zcj.common.cluster.Shards;
import com.zcj.ingestion.CorpusSource;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * One data member (standing in for an indexer) and three ingestion workers (lite members)
 * in one JVM: every submitted book is downloaded once, stored on two different workers with
 * the same checksums, confirmed and only then handed to indexing; a node that never ingested
 * a book reads it from a holder; after a worker crashes in the middle of a batch, every book
 * is still confirmed and the lost copies are re-created on the surviving workers.
 *
 * Tagged "cluster": run with
 * {@code ./mvnw test -pl ingestion-service -am -Dgroups=cluster -Dtest.excludedGroups=none}.
 */
@Tag("cluster")
class IngestionClusterTest {

    private static final int FIRST = 500_000;
    private static final int SHARDS = 4;

    @Test
    void booksAreReplicatedConfirmedAndSurviveTheLossOfAWorker() throws Exception {
        String cluster = "ingest-test-" + UUID.randomUUID();
        Path base = Files.createTempDirectory("ingest-cluster");
        HazelcastInstance data = Hazelcast.newHazelcastInstance(
                HazelcastConfigs.member(cluster, "data-1", 5901, "", List.of("127.0.0.1:5901"), false));
        IngestionClusterSettings settings = new IngestionClusterSettings("x", 0, "", cluster,
                List.of("127.0.0.1:5901"), 5901, "", true, SHARDS, 2, 2, Duration.ofSeconds(6), 5,
                Duration.ofSeconds(3), base, base).withTiming(Duration.ofSeconds(6), Duration.ofSeconds(3));
        CorpusSource source = new CorpusSource(Path.of("..", "sample_data"), FIRST);
        List<ClusterIngestionApp.Running> workers = new ArrayList<>();
        try {
            for (int i = 1; i <= 3; i++) {
                IngestionClusterSettings s = settings.withWorker("w" + i, freePort(), base.resolve("w" + i));
                workers.add(ClusterIngestionApp.start(s, Hazelcast.newHazelcastInstance(
                        ClusterIngestionApp.memberConfig(s)), source));
            }
            IMap<Integer, DocumentRecord> documents = data.getMap(Ingest.DOCUMENTS_MAP);
            waitFor(() -> data.<String, String>getMap(Ingest.WORKERS_MAP).size() == 3, 20, "3 live workers");

            // 1. A batch of 30 books submitted through one worker
            IngestTaskQueue submitter = workers.get(0).queue();
            for (int id = FIRST; id < FIRST + 30; id++) {
                assertEquals("queued", submitter.submit(id, "test", false).status());
            }
            // Asking again for a book does not create a second task
            assertTrue(Set.of("already_queued", "already_available")
                    .contains(submitter.submit(FIRST, "test", false).status()));
            waitFor(() -> documents.size() == 30, 60, "30 confirmed documents");

            Map<String, Integer> downloadedBy = new HashMap<>();
            for (int id = FIRST; id < FIRST + 30; id++) {
                DocumentRecord r = documents.get(id);
                assertEquals(2, r.holders().size(), "two copies of " + id);
                assertNotEquals(r.holders().get(0).worker(), r.holders().get(1).worker());
                assertEquals(DocumentReplicas.sha256(source.fetchParts(id).body()), r.bodySha256());
                for (DocumentRecord.Holder h : r.holders()) {
                    assertTrue(DocumentReplicas.matches(r, DocumentReplicas.download(h.url(), id, Duration.ofSeconds(5))));
                }
                downloadedBy.merge(r.ingestedBy(), 1, Integer::sum);
            }
            assertTrue(downloadedBy.size() >= 2, "work shared by several workers: " + downloadedBy);
            assertEquals("already_available", submitter.submit(FIRST + 3, "test", false).status());

            // Every confirmed book has its indexing task in the queue of its shard
            Set<Integer> queuedForIndexing = new HashSet<>();
            int indexTasks = 0;
            for (int shard = 0; shard < SHARDS; shard++) {
                for (IndexTask t : data.<IndexTask>getQueue(Shards.taskQueue(shard))) {
                    assertEquals(shard, Shards.shardOf(t.bookId(), SHARDS));
                    queuedForIndexing.add(t.bookId());
                    indexTasks++;
                }
            }
            assertEquals(30, queuedForIndexing.size());
            assertEquals(30, indexTasks);

            // 2. A node that never ingested the books (a new indexer) reads them from a holder
            Datalake fresh = new Datalake(base.resolve("new-indexer"));
            var fetched = DocumentReplicas.fetch(data, fresh, FIRST + 7, Duration.ofSeconds(5)).orElseThrow();
            assertTrue(fetched.location().startsWith("http://"), fetched.location());
            assertEquals(documents.get(FIRST + 7).bodySha256(), DocumentReplicas.sha256(fetched.parts().body()));
            assertEquals("local", DocumentReplicas.fetch(data, fresh, FIRST + 7, Duration.ofSeconds(5))
                    .orElseThrow().location());
            assertFalse(DocumentReplicas.fetch(data, fresh, FIRST + 999, Duration.ofSeconds(5)).isPresent());

            // 3. Crash of worker 2 in the middle of a second batch
            for (int id = FIRST + 30; id < FIRST + 90; id++) {
                submitter.submit(id, "test", false);
            }
            waitFor(() -> documents.size() >= 40, 60, "second batch started");
            workers.get(1).crash();
            waitFor(() -> documents.size() == 90, 90, "every book confirmed after the crash");
            assertEquals(0, data.getMap(Ingest.DEAD_LETTER_MAP).size());
            // Tasks the crashed worker held are requeued when their lease expires, then acknowledged
            waitFor(() -> data.getMap(Ingest.IN_FLIGHT_MAP).isEmpty()
                    && data.getQueue(Ingest.TASK_QUEUE).isEmpty(), 60, "no task left in flight");

            // Lost copies are re-created: every book has 2 valid live copies again (w1, w3)
            waitFor(() -> {
                Set<String> live = data.<String, String>getMap(Ingest.WORKERS_MAP).keySet();
                return !live.contains("w2") && documents.values().stream().allMatch(r -> r.liveHolders(live).size() == 2);
            }, 90, "replication repaired on the surviving workers");
            for (DocumentRecord r : documents.values()) {
                for (DocumentRecord.Holder h : r.liveHolders(Set.of("w1", "w3"))) {
                    GutenbergBook.Parts p = DocumentReplicas.download(h.url(), r.bookId(), Duration.ofSeconds(5));
                    assertTrue(DocumentReplicas.matches(r, p));
                }
            }
            // Indexing tasks: at least one per book (a repeated delivery may add a duplicate, which is idempotent)
            Set<Integer> books = new HashSet<>();
            for (int shard = 0; shard < SHARDS; shard++) {
                data.<IndexTask>getQueue(Shards.taskQueue(shard)).forEach(t -> books.add(t.bookId()));
            }
            assertEquals(90, books.size());
            assertTrue(Files.readAllLines(base.resolve("w1").resolve("evidence").resolve("w1-ingest-tasks.csv")).size() > 1);
        } finally {
            for (ClusterIngestionApp.Running w : workers) {
                try {
                    w.close();
                } catch (Exception ignored) {
                    // already crashed
                }
            }
            data.shutdown();
        }
    }

    private static int freePort() throws Exception {
        try (ServerSocket s = new ServerSocket(0)) {
            return s.getLocalPort();
        }
    }

    private static void waitFor(BooleanSupplier condition, int seconds, String what) throws InterruptedException {
        long deadline = System.currentTimeMillis() + seconds * 1000L;
        while (System.currentTimeMillis() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            Thread.sleep(200);
        }
        throw new AssertionError("timeout waiting for: " + what);
    }
}
