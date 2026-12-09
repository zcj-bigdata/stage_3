package com.zcj.indexing.cluster;

import com.hazelcast.core.HazelcastInstance;
import com.zcj.common.Datalake;
import com.zcj.common.Http;
import com.zcj.common.cluster.ShardVersion;
import com.zcj.common.cluster.Shards;
import com.zcj.common.memindex.MemoryIndex;
import io.javalin.Javalin;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Indexing Service in cluster mode ({@code INDEXING_MODE=cluster}): a Hazelcast member plus
 * an {@link IndexingWorker}. HTTP endpoints:
 *
 * <pre>
 *   GET /status                               health check (common to every service)
 *   GET /index/cluster/status                 worker, owned shards, local and published versions, queues
 *   GET /index/evidence                       CSV of the tasks acknowledged by this worker
 *   GET /index/snapshots/{shard}/{version}    design A, internal: SQLite file of a published shard version
 *   GET /index/placement                      design B: partitions per member, primary/backup entries
 *   GET /index/locate/{term}                  design B: partition and owner member of a term
 *   GET /index/memory/search?q=...            design B: reference query with the member of every lookup
 * </pre>
 *
 * The snapshot endpoint is internal (indexers and search replicas download from it) and must
 * not be exposed through the public search gateway.
 */
public final class ClusterIndexingApp {

    private ClusterIndexingApp() {
    }

    /** Everything a running indexer holds, so tests can start and stop several in one JVM. */
    public record Running(HazelcastInstance hz, IndexingWorker worker, Javalin http,
                          ShardOwnership ownership, IndexTaskQueue queue) implements AutoCloseable {
        @Override
        public void close() throws Exception {
            worker.close();
            http.stop();
            hz.shutdown();
        }

        /** Simulated crash: no clean release, HTTP and Hazelcast member gone at once. */
        public void crash() throws Exception {
            worker.halt();
            http.stop();
            hz.getLifecycleService().terminate();
        }
    }

    public static void main(String[] args) throws Exception {
        ClusterSettings settings = ClusterSettings.fromEnvironment();
        HazelcastInstance hz = HazelcastSetup.start(settings);
        // Documents of the distributed ingestion (any holder), or of the local datalake
        Running running = start(settings, hz, DocumentSource.cluster(hz, new Datalake(settings.datalakePath())));
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            try {
                running.close();
            } catch (Exception ignored) {
                // shutting down
            }
        }));
    }

    public static Running start(ClusterSettings settings, HazelcastInstance hz, DocumentSource documents)
            throws Exception {
        ShardStore store = new ShardStore(settings.shardDir());
        ShardOwnership ownership = new ShardOwnership(hz, settings);
        IndexTaskQueue queue = new HazelcastIndexTaskQueue(hz, settings.shardCount(), settings.workerId(),
                settings.taskLease(), settings.maxAttempts());
        boolean designB = settings.design().equals("B");
        BatchIndexer indexer = designB
                ? new MemoryIndexer(hz, settings, ownership, queue, documents)
                : new ShardIndexer(hz, settings, store, ownership, queue, documents);
        IndexingWorker worker = new IndexingWorker(settings, ownership, queue, indexer);
        MemoryIndex memoryIndex = new MemoryIndex(hz);

        Javalin app = Http.create("indexing-service");
        app.get("/index/snapshots/{shard}/{version}", ctx -> {
            int shard = Integer.parseInt(ctx.pathParam("shard"));
            long version = Long.parseLong(ctx.pathParam("version"));
            Path file = store.snapshotFile(shard, version);
            if (!Files.isRegularFile(file)) {
                ctx.status(404);
                Http.json(ctx, com.zcj.common.ApiError.notFound(
                        "snapshot of shard " + shard + " v" + version + " not on this node"));
                return;
            }
            ctx.contentType("application/vnd.sqlite3");
            ctx.header("Content-Length", Long.toString(Files.size(file)));
            ctx.result(Files.newInputStream(file));
        });
        // Evidence of the tasks acknowledged by this worker (node-by-task matrix), as CSV
        Path evidenceFile = settings.evidenceDir().resolve(settings.workerId() + "-index-tasks.csv");
        app.get("/index/evidence", ctx -> {
            ctx.contentType("text/csv; charset=utf-8");
            if (Files.isRegularFile(evidenceFile)) {
                ctx.result(Files.newInputStream(evidenceFile));
            } else {
                ctx.result(new java.io.ByteArrayInputStream(new byte[0]));
            }
        });
        app.get("/index/cluster/status", ctx -> {
            Map<String, ShardVersion> published = new LinkedHashMap<>();
            hz.<Integer, ShardVersion>getMap(Shards.MANIFEST_MAP)
                    .forEach((shard, v) -> published.put(Integer.toString(shard), v));
            Map<String, Object> local = new LinkedHashMap<>();
            Map<String, Integer> queued = new LinkedHashMap<>();
            for (int shard = 0; shard < settings.shardCount(); shard++) {
                queued.put(Integer.toString(shard), queue.queued(shard));
            }
            if (!designB) {
                for (int shard : ownership.ownedShards()) {
                    local.put(Integer.toString(shard), store.state(shard));
                }
            }
            Map<String, Object> body = new LinkedHashMap<>();
            body.put("worker", settings.workerId());
            body.put("design", settings.design());
            body.put("url", settings.advertisedUrl());
            body.put("hazelcast_member", hz.getCluster().getLocalMember().getAddress().toString());
            body.put("cluster_members", hz.getCluster().getMembers().size());
            body.put("shard_count", settings.shardCount());
            body.put("owned_shards", ownership.ownedShards());
            body.put("owners", ownership.allOwners());
            body.put("live_indexers", ownership.liveWorkers());
            body.put("local_versions", local);
            body.put("manifest", published);
            body.put("queued", queued);
            body.put("in_flight", queue.inFlight());
            body.put("acknowledged_by_this_worker", worker.acknowledged());
            body.put("resources", ResourceUsage.sample());
            Http.json(ctx, body);
        });
        // Design B, internal endpoints: where the partitions and their backups are, and a
        // reference query that shows on which member each term was looked up.
        app.get("/index/placement", ctx -> Http.json(ctx, memoryIndex.placement(Duration.ofSeconds(10))));
        app.get("/index/locate/{term}", ctx -> Http.json(ctx, memoryIndex.locate(ctx.pathParam("term"))));
        app.get("/index/memory/search", ctx -> {
            String q = ctx.queryParam("q");
            if (q == null || q.isBlank()) {
                throw new IllegalArgumentException("q is required");
            }
            String year = ctx.queryParam("year");
            String offset = ctx.queryParam("offset");
            String limit = ctx.queryParam("limit");
            Http.json(ctx, memoryIndex.search(q, ctx.queryParam("author"), ctx.queryParam("language"),
                    year == null ? null : Integer.valueOf(year),
                    offset == null ? 0 : Integer.parseInt(offset),
                    limit == null ? 20 : Integer.parseInt(limit),
                    Duration.ofSeconds(10)));
        });
        app.start(settings.port());
        worker.start();
        System.out.printf("[INDEXING] cluster mode, design %s: worker %s on %s, %d shards, Hazelcast members %s%n",
                settings.design(), settings.workerId(), settings.advertisedUrl(), settings.shardCount(),
                settings.members());
        return new Running(hz, worker, app, ownership, queue);
    }
}
