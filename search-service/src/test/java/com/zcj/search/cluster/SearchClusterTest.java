package com.zcj.search.cluster;

import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.hazelcast.core.Hazelcast;
import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.map.IMap;
import com.zcj.common.GutenbergBook;
import com.zcj.common.cluster.HazelcastConfigs;
import com.zcj.common.cluster.ShardVersion;
import com.zcj.common.cluster.Shards;
import com.zcj.common.cluster.SnapshotFiles;
import com.zcj.common.memindex.MemoryIndex;
import com.zcj.search.LocalBackend;
import com.zcj.search.SampleDataSeeder;
import com.zcj.search.SearchQuery;
import com.zcj.search.SearchRepository;
import io.javalin.Javalin;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.net.ServerSocket;
import java.net.URI;
import java.net.URLDecoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.Statement;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Search replicas of both designs against a real Hazelcast cluster in one JVM:
 * <ul>
 *   <li>the answers of design A (merged shard copies) and design B (distributed in-memory
 *       index) are identical to the Stage 2 search over one datamart with the same books;</li>
 *   <li>design A follows new versions of the manifest, serves its copies to other replicas
 *       when the indexer is gone, and stops being ready when it falls behind;</li>
 *   <li>design B stops being ready when no data member holds the index.</li>
 * </ul>
 *
 * Tagged "cluster": run with
 * {@code ./mvnw test -pl search-service -am -Dgroups=cluster -Dtest.excludedGroups=none}.
 */
@Tag("cluster")
class SearchClusterTest {

    private static final int SHARDS = 4;
    private static final Path SAMPLES = Path.of("..", "sample_data");
    private static final HttpClient HTTP = HttpClient.newHttpClient();

    /** Queries of the equivalence check: words, AND, filters, pagination, no match, heavy query. */
    private static final List<String> QUERIES = List.of(
            "q=darcy",
            "q=the",
            "q=monster%20creature",
            "q=love&author=austen",
            "q=the&language=en&limit=2&offset=1",
            "q=the&year=1998",
            "q=the&offset=3&limit=2",
            "q=zzzzqx",
            "q=it%20was%20the%20best%20of%20times");

    // ------------------------------------------------------------------ design A

    @Test
    void designAAnswersLikeOneDatamartAndFollowsTheManifest() throws Exception {
        Path base = Files.createTempDirectory("search-a");
        Path full = base.resolve("full.db");
        SampleDataSeeder.seed(SAMPLES, full.toString());
        LocalBackend reference = new LocalBackend(new SearchRepository(full.toString(), false));

        // "Indexer": shard files served over HTTP like /index/snapshots/{shard}/{version}
        Map<String, Path> served = new ConcurrentHashMap<>();
        Javalin indexer = Javalin.create().get("/index/snapshots/{shard}/{version}", ctx -> {
            Path file = served.get(ctx.pathParam("shard") + ":" + ctx.pathParam("version"));
            if (file == null) {
                ctx.status(404);
            } else {
                ctx.result(Files.readAllBytes(file));
            }
        }).start(freePort());
        String indexerUrl = "http://127.0.0.1:" + indexer.port();

        String cluster = "search-it-" + UUID.randomUUID();
        HazelcastInstance data = dataMember(cluster);
        IMap<Integer, ShardVersion> manifest = data.getMap(Shards.MANIFEST_MAP);
        for (int shard = 0; shard < SHARDS; shard++) {
            publish(manifest, served, indexerUrl, base, full, shard, 1, List.of());
        }

        List<SearchClusterApp.Running> replicas = new ArrayList<>();
        try {
            SearchClusterApp.Running r1 = replica(cluster, "A", "search-1", base);
            SearchClusterApp.Running r2 = replica(cluster, "A", "search-2", base);
            replicas.add(r1);
            replicas.add(r2);
            String u1 = url(r1);
            String u2 = url(r2);
            await("replicas ready", Duration.ofSeconds(60), () -> ready(u1) && ready(u2));

            // Same answers as the Stage 2 search over one datamart, on both replicas
            for (String q : QUERIES) {
                JsonObject expected = expected(reference, q);
                for (String u : List.of(u1, u2)) {
                    HttpResponse<String> response = get(u + "/search?" + q);
                    assertEquals(200, response.statusCode(), q);
                    assertEquals(expected, summary(response.body()), "design A, " + q + " on " + u);
                }
            }
            HttpResponse<String> darcy = get(u1 + "/search?q=darcy");
            assertEquals("search-1", darcy.headers().firstValue("X-Served-By").orElse(""));
            assertTrue(darcy.headers().firstValue("X-Index-State").orElse("").contains("2=v1"));
            assertEquals(200, get(u2 + "/books/1342").statusCode());
            assertEquals(JsonParser.parseString(com.zcj.common.Json.toJson(reference.filterValues())),
                    JsonParser.parseString(get(u2 + "/search/filters").body()));

            // A new version of shard 2 without book 98: both replicas switch to it
            publish(manifest, served, indexerUrl, base, full, 2, 2, List.of(98));
            await("v2 of shard 2 served", Duration.ofSeconds(30), () ->
                    totalOf(u1, "q=the") == 4 && totalOf(u2, "q=the") == 4);
            assertTrue(get(u1 + "/search?q=the").headers().firstValue("X-Index-State").orElse("").contains("2=v2"));

            // The indexer is gone: a new replica copies every shard from the other replicas
            indexer.stop();
            SearchClusterApp.Running r3 = replica(cluster, "A", "search-3", base);
            replicas.add(r3);
            String u3 = url(r3);
            await("replica 3 ready from the holders", Duration.ofSeconds(60), () -> ready(u3));
            assertEquals(4, totalOf(u3, "q=the"));
            String events = Files.readString(base.resolve("search-3").resolve("evidence")
                    .resolve("search-3-search-events.csv"));
            assertTrue(events.contains("from=" + u1) || events.contains("from=" + u2),
                    "replica 3 loaded from another replica:\n" + events);

            // A version nobody can serve: the replicas stay on v1 and stop being ready
            manifest.put(0, new ShardVersion(0, 2, 1, "test", indexerUrl + "/index/snapshots/0/2",
                    "0".repeat(64), 1, 1, 1, System.currentTimeMillis()));
            await("replicas behind become unready", Duration.ofSeconds(30), () -> !ready(u1) && !ready(u3));
            HttpResponse<String> refused = get(u1 + "/search?q=darcy");
            assertEquals(503, refused.statusCode());
            assertTrue(refused.body().contains("not_ready"));
        } finally {
            for (SearchClusterApp.Running r : replicas) {
                r.close();
            }
            indexer.stop();
            data.shutdown();
        }
    }

    // ------------------------------------------------------------------ design B

    @Test
    void designBAnswersLikeOneDatamartAndNeedsADataMember() throws Exception {
        Path base = Files.createTempDirectory("search-b");
        Path full = base.resolve("full.db");
        SampleDataSeeder.seed(SAMPLES, full.toString());
        LocalBackend reference = new LocalBackend(new SearchRepository(full.toString(), false));

        String cluster = "search-it-" + UUID.randomUUID();
        HazelcastInstance data = dataMember(cluster);
        MemoryIndex index = new MemoryIndex(data);
        try (var files = Files.list(SAMPLES)) {
            for (Path file : files.filter(p -> p.getFileName().toString().matches("pg\\d+\\.txt")).toList()) {
                String name = file.getFileName().toString();
                GutenbergBook.Parts parts = GutenbergBook.split(Files.readString(file));
                index.write(Integer.parseInt(name.substring(2, name.length() - 4)), parts.header(), parts.body(),
                        "task", "test");
            }
        }

        SearchClusterApp.Running replica = replica(cluster, "B", "search-b1", base);
        try {
            String u = url(replica);
            await("replica ready", Duration.ofSeconds(60), () -> ready(u));
            for (String q : QUERIES) {
                HttpResponse<String> response = get(u + "/search?" + q);
                assertEquals(200, response.statusCode(), q);
                assertEquals(expected(reference, q), summary(response.body()), "design B, " + q);
            }
            HttpResponse<String> darcy = get(u + "/search?q=darcy");
            assertTrue(darcy.headers().firstValue("X-Index-State").orElse("").startsWith("B:darcy@data-1"));
            assertEquals(200, get(u + "/books/84").statusCode());
            assertEquals(404, get(u + "/books/999999").statusCode());
            assertEquals(JsonParser.parseString(com.zcj.common.Json.toJson(reference.filterValues())),
                    JsonParser.parseString(get(u + "/search/filters").body()));

            // No data member left: the index is not reachable, the replica is not ready
            data.getLifecycleService().terminate();
            await("replica unready without data members", Duration.ofSeconds(30), () -> !ready(u));
        } finally {
            replica.close();
            data.shutdown();
        }
    }

    // ------------------------------------------------------------------ helpers

    private static HazelcastInstance dataMember(String cluster) {
        return Hazelcast.newHazelcastInstance(HazelcastConfigs.member(cluster, "data-1", 5701, "",
                List.of("127.0.0.1"), false));
    }

    private static SearchClusterApp.Running replica(String cluster, String design, String worker, Path base)
            throws Exception {
        int port = freePort();
        SearchClusterSettings settings = new SearchClusterSettings(design, worker, port, "http://127.0.0.1:" + port,
                50, cluster, List.of("127.0.0.1"), 5701, "", SHARDS, base.resolve(worker).resolve("search"),
                base.resolve(worker).resolve("evidence"), Duration.ofSeconds(3), Duration.ofSeconds(1),
                Duration.ofSeconds(10), Duration.ofSeconds(10), "", "zcj-search", "1s");
        HazelcastInstance hz = Hazelcast.newHazelcastInstance(HazelcastConfigs.member(cluster, worker, 5701, "",
                List.of("127.0.0.1"), true));
        return SearchClusterApp.start(settings, hz);
    }

    /**
     * Publishes {@code version} of a shard: a copy of the full datamart with only the books of
     * that shard (minus {@code removed}), served by the test indexer and entered in the manifest.
     */
    private static void publish(IMap<Integer, ShardVersion> manifest, Map<String, Path> served, String indexerUrl,
                                Path base, Path full, int shard, long version, List<Integer> removed) throws Exception {
        Path file = base.resolve("published-" + shard + "-" + version + ".db");
        Files.copy(full, file, StandardCopyOption.REPLACE_EXISTING);
        long books;
        long postings;
        try (Connection conn = DriverManager.getConnection("jdbc:sqlite:" + file);
             Statement st = conn.createStatement()) {
            st.execute("PRAGMA journal_mode=DELETE");
            String keep = "book_id % " + SHARDS + " = " + shard
                    + (removed.isEmpty() ? "" : " AND book_id NOT IN (" + String.join(",",
                    removed.stream().map(String::valueOf).toList()) + ")");
            st.execute("DELETE FROM postings WHERE NOT (" + keep + ")");
            st.execute("DELETE FROM books WHERE NOT (" + keep + ")");
            st.execute("VACUUM");
            books = count(st, "SELECT COUNT(*) FROM books");
            postings = count(st, "SELECT COUNT(*) FROM postings");
        }
        served.put(shard + ":" + version, file);
        manifest.put(shard, new ShardVersion(shard, version, 1, "test-indexer",
                indexerUrl + "/index/snapshots/" + shard + "/" + version, SnapshotFiles.sha256(file),
                Files.size(file), (int) books, postings, System.currentTimeMillis()));
    }

    private static long count(Statement st, String sql) throws Exception {
        try (var rs = st.executeQuery(sql)) {
            return rs.next() ? rs.getLong(1) : 0;
        }
    }

    /** total and (book_id, hits) of every result: what must be equal between designs. */
    private static JsonObject summary(String body) {
        JsonObject json = JsonParser.parseString(body).getAsJsonObject();
        JsonObject out = new JsonObject();
        out.add("total", json.get("total"));
        JsonArray results = new JsonArray();
        for (JsonElement e : json.getAsJsonArray("results")) {
            JsonObject r = new JsonObject();
            r.add("book_id", e.getAsJsonObject().get("book_id"));
            r.add("hits", e.getAsJsonObject().get("hits"));
            results.add(r);
        }
        out.add("results", results);
        return out;
    }

    private static JsonObject expected(LocalBackend reference, String query) throws Exception {
        Map<String, String> params = new HashMap<>();
        for (String pair : query.split("&")) {
            String[] kv = pair.split("=", 2);
            params.put(kv[0], URLDecoder.decode(kv[1], StandardCharsets.UTF_8));
        }
        SearchRepository.Page page = reference.search(SearchQuery.parse(params::get)).page();
        JsonObject out = new JsonObject();
        out.addProperty("total", page.total());
        JsonArray results = new JsonArray();
        for (SearchRepository.BookResult r : page.results()) {
            JsonObject o = new JsonObject();
            o.addProperty("book_id", r.bookId());
            o.addProperty("hits", r.hits());
            results.add(o);
        }
        out.add("results", results);
        return out;
    }

    private static long totalOf(String url, String query) {
        try {
            HttpResponse<String> r = get(url + "/search?" + query);
            return r.statusCode() == 200
                    ? JsonParser.parseString(r.body()).getAsJsonObject().get("total").getAsLong() : -1;
        } catch (Exception e) {
            return -1;
        }
    }

    private static boolean ready(String url) {
        try {
            return get(url + "/ready").statusCode() == 200;
        } catch (Exception e) {
            return false;
        }
    }

    private static HttpResponse<String> get(String url) throws Exception {
        return HTTP.send(HttpRequest.newBuilder(URI.create(url)).timeout(Duration.ofSeconds(20)).build(),
                HttpResponse.BodyHandlers.ofString());
    }

    private static String url(SearchClusterApp.Running r) {
        return "http://127.0.0.1:" + r.http().port();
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
}
