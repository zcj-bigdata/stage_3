package com.zcj.indexing.cluster;

import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.map.IMap;
import com.zcj.common.GutenbergBook;
import com.zcj.common.cluster.BookPublication;
import com.zcj.common.cluster.IndexTask;
import com.zcj.common.cluster.Shards;
import com.zcj.common.memindex.MemoryBook;
import com.zcj.common.memindex.MemoryIndex;
import com.zcj.common.memindex.PlacementTask;
import com.zcj.common.memindex.PostingKey;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;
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
 * Design B with two members: books indexed into the in-memory index by both indexers,
 * queries executed on the members that own the terms, re-indexing without duplicates,
 * one backup of every entry on the other member, and no data lost when one member crashes.
 *
 * Tagged "cluster": run with
 * {@code ./mvnw test -pl indexing-service -am -Dgroups=cluster -Dtest.excludedGroups=none}.
 */
@Tag("cluster")
class MemoryIndexClusterTest {

    private static final List<Integer> SAMPLES = List.of(11, 84, 98, 1342, 1661);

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

    private static long postingsOf(HazelcastInstance hz, int bookId) {
        IMap<PostingKey, String> postings = hz.getMap(MemoryIndex.POSTINGS_MAP);
        return postings.keySet().stream().filter(k -> k.getBookId() == bookId).count();
    }

    @Test
    void inMemoryIndexIsSharedQueriedWhereTheDataIsAndSurvivesALostMember() throws Exception {
        Path base = Files.createTempDirectory("memory-it");
        ClusterSettings template = new ClusterSettings("template", 0, "", "it-b-" + UUID.randomUUID(),
                List.of("127.0.0.1"), 5701, "", 4, base, base, Duration.ofSeconds(3), Duration.ofSeconds(10),
                5, 20, base, "B");
        DocumentSource docs = documents();
        ClusterSettings a = template.withWorker("worker-a", freePort(), base.resolve("a"));
        ClusterSettings b = template.withWorker("worker-b", freePort(), base.resolve("b"));
        ClusterIndexingApp.Running nodeA = ClusterIndexingApp.start(a, HazelcastSetup.start(a), docs);
        ClusterIndexingApp.Running nodeB = ClusterIndexingApp.start(b, HazelcastSetup.start(b), docs);
        try {
            HazelcastInstance hz = nodeB.hz();
            MemoryIndex index = new MemoryIndex(hz);
            IMap<Integer, BookPublication> published = hz.getMap(Shards.PUBLISHED_BOOKS_MAP);
            await("two members", Duration.ofSeconds(30), () -> hz.getCluster().getMembers().size() == 2);
            await("shards balanced", Duration.ofSeconds(30), () ->
                    nodeA.ownership().ownedShards().size() == 2 && nodeB.ownership().ownedShards().size() == 2);

            for (int k = 0; k < 2; k++) {
                for (int sample : SAMPLES) {
                    nodeA.queue().submit(IndexTask.create(sample + 10000 * k, "test"));
                }
            }
            await("10 books published", Duration.ofSeconds(60), () -> published.size() == 10);
            Set<String> indexers = new HashSet<>();
            published.values().forEach(p -> indexers.add(p.worker()));
            assertEquals(Set.of("worker-a", "worker-b"), indexers);

            // Same answer as Stage 2: darcy -> Pride and Prejudice (and its copy), 432 hits
            MemoryIndex.SearchResult darcy = index.search("darcy", null, null, null, 0, 20, Duration.ofSeconds(10));
            assertEquals(2, darcy.total());
            assertEquals(List.of(1342, 11342), darcy.results().stream().map(MemoryIndex.Result::bookId).toList());
            assertEquals(432, darcy.results().get(0).hits());
            assertEquals(index.locate("darcy").member(), darcy.lookups().get(0).member(),
                    "the lookup must run on the owner of the term's partition");

            // Re-indexing publishes a new generation and leaves no duplicate postings
            long before = postingsOf(hz, 1342);
            MemoryBook first = hz.<Integer, MemoryBook>getMap(MemoryIndex.BOOKS_MAP).get(1342);
            nodeA.queue().submit(IndexTask.create(1342, "test"));
            await("generation 2 of book 1342", Duration.ofSeconds(30), () ->
                    hz.<Integer, MemoryBook>getMap(MemoryIndex.BOOKS_MAP).get(1342).generation() == first.generation() + 1);
            await("old generation removed", Duration.ofSeconds(10), () -> postingsOf(hz, 1342) == before);
            assertEquals(432, index.search("darcy", null, null, null, 0, 1, Duration.ofSeconds(10))
                    .results().get(0).hits());

            // Every entry has exactly one backup on the other member
            MemoryIndex.Placement placement = index.placement(Duration.ofSeconds(10));
            assertEquals(2, placement.members().size());
            long primary = placement.members().stream().mapToLong(PlacementTask.MemberPlacement::postingsPrimary).sum();
            long backup = placement.members().stream().mapToLong(PlacementTask.MemberPlacement::postingsBackup).sum();
            assertEquals(hz.getMap(MemoryIndex.POSTINGS_MAP).size(), primary);
            assertEquals(primary, backup);

            // Member A crashes: its partitions are served from the backups on B
            nodeA.crash();
            await("one member", Duration.ofSeconds(30), () -> hz.getCluster().getMembers().size() == 1);
            // (while partitions migrate a lookup can fail once: the check is retried, the data must be there)
            await("darcy found after the crash", Duration.ofSeconds(30), () -> {
                try {
                    return index.search("darcy", null, null, null, 0, 20, Duration.ofSeconds(10)).results().stream()
                            .map(MemoryIndex.Result::bookId).toList().equals(List.of(1342, 11342));
                } catch (Exception e) {
                    return false;
                }
            });
            assertEquals(10, hz.getMap(MemoryIndex.BOOKS_MAP).size());

            // B takes over every shard and keeps indexing
            await("B owns all shards", Duration.ofSeconds(60), () -> nodeB.ownership().ownedShards().size() == 4);
            for (int sample : SAMPLES) {
                nodeB.queue().submit(IndexTask.create(sample + 20000, "test"));
            }
            await("15 books published", Duration.ofSeconds(60), () -> published.size() == 15);
            assertEquals(3, index.search("darcy", null, null, null, 0, 20, Duration.ofSeconds(10)).total());
        } finally {
            nodeB.close();
        }
    }
}
