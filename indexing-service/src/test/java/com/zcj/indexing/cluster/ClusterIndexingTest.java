package com.zcj.indexing.cluster;

import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.map.IMap;
import com.zcj.common.GutenbergBook;
import com.zcj.common.cluster.BookPublication;
import com.zcj.common.cluster.IndexTask;
import com.zcj.common.cluster.ShardVersion;
import com.zcj.common.cluster.Shards;
import com.zcj.common.cluster.SnapshotFiles;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Duration;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Two indexers (two Hazelcast members) in one JVM: every book is indexed and published once
 * per shard, both workers take part, and after one of them crashes the survivor takes its
 * shards over (rebuilding them, since the crashed node cannot serve its snapshots) without
 * losing any acknowledged book.
 *
 * Tagged "cluster": not part of the ordinary build. Run with
 * {@code ./mvnw test -pl indexing-service -am -Dgroups=cluster -Dtest.excludedGroups=none}.
 */
@Tag("cluster")
class ClusterIndexingTest {

    private static final List<Integer> SAMPLES = List.of(11, 84, 98, 1342, 1661);

    /** Documents in memory: copy k of a sample book gets id sample + 10000 * k (same shard mod 4). */
    private static DocumentSource documents() throws Exception {
        Map<Integer, GutenbergBook.Parts> parts = new HashMap<>();
        for (int sample : SAMPLES) {
            parts.put(sample, GutenbergBook.split(Files.readString(Path.of("..", "sample_data", "pg" + sample + ".txt"))));
        }
        return bookId -> {
            GutenbergBook.Parts p = parts.get(bookId % 10000);
            return p == null ? Optional.empty()
                    : Optional.of(new DocumentSource.Document(bookId, p.header(), p.body(), "mem:" + bookId));
        };
    }

    private static int freePort() throws Exception {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }

    private static void await(String what, Duration timeout, BooleanSupplier condition) throws InterruptedException {
        long end = System.nanoTime() + timeout.toNanos();
        while (System.nanoTime() < end) {
            if (condition.getAsBoolean()) {
                return;
            }
            Thread.sleep(200);
        }
        throw new AssertionError("timed out waiting for " + what);
    }

    /** Books of every published shard, read from the snapshots that search would download. */
    private static Set<Integer> booksInPublishedSnapshots(HazelcastInstance hz, Path tmp) throws Exception {
        Set<Integer> books = new HashSet<>();
        IMap<Integer, ShardVersion> manifest = hz.getMap(Shards.MANIFEST_MAP);
        for (ShardVersion v : manifest.values()) {
            Path file = tmp.resolve("check-" + v.shard() + "-" + v.version() + "-" + UUID.randomUUID() + ".db");
            SnapshotFiles.download(v.url(), v.sha256(), file, Duration.ofSeconds(30));
            try (Connection conn = DriverManager.getConnection("jdbc:sqlite:" + file);
                 Statement st = conn.createStatement();
                 ResultSet rs = st.executeQuery("SELECT book_id FROM books")) {
                int count = 0;
                while (rs.next()) {
                    int bookId = rs.getInt(1);
                    assertEquals(v.shard(), Shards.shardOf(bookId, 4), "book in the wrong shard");
                    assertTrue(books.add(bookId), "book " + bookId + " in two shards");
                    count++;
                }
                assertEquals(v.books(), count, "manifest count of shard " + v.shard());
            }
        }
        return books;
    }

    @Test
    void twoIndexersShareTheShardsAndSurviveTheLossOfOne() throws Exception {
        Path base = Files.createTempDirectory("cluster-it");
        String clusterName = "it-" + UUID.randomUUID();
        ClusterSettings template = new ClusterSettings("template", 0, "", clusterName, List.of("127.0.0.1"),
                5701, "", 4, base, base, Duration.ofSeconds(3), Duration.ofSeconds(10), 5, 20, base, "A");
        DocumentSource docs = documents();

        ClusterSettings a = template.withWorker("worker-a", freePort(), base.resolve("a"));
        ClusterSettings b = template.withWorker("worker-b", freePort(), base.resolve("b"));
        ClusterIndexingApp.Running nodeA = ClusterIndexingApp.start(a, HazelcastSetup.start(a), docs);
        ClusterIndexingApp.Running nodeB = ClusterIndexingApp.start(b, HazelcastSetup.start(b), docs);
        try {
            HazelcastInstance hz = nodeB.hz();
            IMap<Integer, BookPublication> published = hz.getMap(Shards.PUBLISHED_BOOKS_MAP);
            await("two members", Duration.ofSeconds(30), () -> hz.getCluster().getMembers().size() == 2);
            await("shards balanced", Duration.ofSeconds(30), () ->
                    nodeA.ownership().ownedShards().size() == 2 && nodeB.ownership().ownedShards().size() == 2);

            // 10 books, all four shards
            Set<Integer> expected = new HashSet<>();
            for (int k = 0; k < 2; k++) {
                for (int sample : SAMPLES) {
                    int bookId = sample + 10000 * k;
                    expected.add(bookId);
                    nodeA.queue().submit(IndexTask.create(bookId, "test"));
                }
            }
            await("10 books published", Duration.ofSeconds(60), () -> published.size() == 10);
            assertEquals(expected, booksInPublishedSnapshots(hz, base));
            assertTrue(Files.readAllLines(a.evidenceDir().resolve("worker-a-index-tasks.csv")).size() > 1);
            assertTrue(Files.readAllLines(b.evidenceDir().resolve("worker-b-index-tasks.csv")).size() > 1);
            Map<Integer, ShardVersion> before = new HashMap<>(hz.<Integer, ShardVersion>getMap(Shards.MANIFEST_MAP));

            // Worker A crashes: no release, its snapshots cannot be downloaded any more
            List<Integer> shardsOfA = nodeA.ownership().ownedShards();
            nodeA.crash();

            // New books for every shard, including the shards of A
            for (int sample : SAMPLES) {
                int bookId = sample + 20000;
                expected.add(bookId);
                nodeB.queue().submit(IndexTask.create(bookId, "test"));
            }
            await("B takes all shards", Duration.ofSeconds(60), () -> nodeB.ownership().ownedShards().size() == 4);
            await("15 books published", Duration.ofSeconds(90), () -> published.size() == 15);

            // No acknowledged book was lost: the shards of A were rebuilt and published by B
            assertEquals(expected, booksInPublishedSnapshots(hz, base));
            for (int shard : shardsOfA) {
                ShardVersion now = hz.<Integer, ShardVersion>getMap(Shards.MANIFEST_MAP).get(shard);
                assertEquals("worker-b", now.worker());
                assertTrue(now.epoch() > before.get(shard).epoch(), "new owner epoch for shard " + shard);
                assertTrue(now.version() > before.get(shard).version());
            }
            await("no task left in flight", Duration.ofSeconds(30), () -> nodeB.queue().inFlight() == 0);
        } finally {
            nodeB.close();
        }
    }
}
