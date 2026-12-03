package com.zcj.indexing.cluster;

import com.hazelcast.core.HazelcastInstance;
import com.zcj.common.Datalake;
import com.zcj.common.Http;
import com.zcj.common.cluster.ShardVersion;
import com.zcj.common.cluster.Shards;
import io.javalin.Javalin;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Indexing Service in cluster mode ({@code INDEXING_MODE=cluster}): a Hazelcast member plus
 * an {@link IndexingWorker}. HTTP endpoints:
 *
 * <pre>
 *   GET /status                               health check (common to every service)
 *   GET /index/cluster/status                 worker, owned shards, local and published versions, queues
 *   GET /index/snapshots/{shard}/{version}    internal: SQLite file of a published shard version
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
        Running running = start(settings, HazelcastSetup.start(settings),
                DocumentSource.datalake(new Datalake(settings.datalakePath())));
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
        ShardIndexer indexer = new ShardIndexer(hz, settings, store, ownership, queue, documents);
        IndexingWorker worker = new IndexingWorker(settings, ownership, queue, indexer);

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
        app.get("/index/cluster/status", ctx -> {
            Map<String, ShardVersion> published = new LinkedHashMap<>();
            hz.<Integer, ShardVersion>getMap(Shards.MANIFEST_MAP)
                    .forEach((shard, v) -> published.put(Integer.toString(shard), v));
            Map<String, Object> local = new LinkedHashMap<>();
            Map<String, Integer> queued = new LinkedHashMap<>();
            for (int shard = 0; shard < settings.shardCount(); shard++) {
                queued.put(Integer.toString(shard), queue.queued(shard));
            }
            for (int shard : ownership.ownedShards()) {
                local.put(Integer.toString(shard), store.state(shard));
            }
            Map<String, Object> body = new LinkedHashMap<>();
            body.put("worker", settings.workerId());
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
            Http.json(ctx, body);
        });
        app.start(settings.port());
        worker.start();
        System.out.printf("[INDEXING] cluster mode: worker %s on %s, %d shards, Hazelcast members %s%n",
                settings.workerId(), settings.advertisedUrl(), settings.shardCount(), settings.members());
        return new Running(hz, worker, app, ownership, queue);
    }
}
