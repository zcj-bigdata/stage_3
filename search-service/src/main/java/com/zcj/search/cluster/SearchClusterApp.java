package com.zcj.search.cluster;

import com.hazelcast.cluster.Member;
import com.hazelcast.core.Hazelcast;
import com.hazelcast.core.HazelcastInstance;
import com.zcj.common.ApiError;
import com.zcj.common.Http;
import com.zcj.common.cluster.HazelcastConfigs;
import com.zcj.common.memindex.MemoryIndex;
import com.zcj.search.App;
import com.zcj.search.SearchBackend;
import com.zcj.search.SearchController;
import com.zcj.search.SearchEvidence;
import io.javalin.Javalin;
import io.javalin.http.HttpStatus;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Search Service in cluster mode (Stage 3): a Hazelcast lite member that serves the Stage 2
 * front-end API from the published index of design A or design B, and registers itself in
 * Consul so that the gateway routes to it while it is ready.
 *
 * <pre>
 *   public (through the gateway):
 *     GET /search, /search/filters, /books/{book_id}        Stage 2 contract
 *   internal (not exposed by the gateway):
 *     GET /status                                            liveness
 *     GET /ready                                             readiness: 200 or 503 (Consul check)
 *     GET /search/cluster/status                             worker, design, members, loaded versions
 *     GET /search/evidence                                   CSV of the requests served by this worker
 *     GET /index/snapshots/{shard}/{version}                 design A: shard copy held by this replica
 * </pre>
 */
public final class SearchClusterApp {

    private SearchClusterApp() {
    }

    /** Everything a running replica holds, so tests can start and stop several in one JVM. */
    public record Running(HazelcastInstance hz, SearchBackend backend, Javalin http,
                          ConsulRegistration consul, SearchEvidence evidence,
                          ScheduledExecutorService monitor) implements AutoCloseable {
        @Override
        public void close() throws Exception {
            consul.close();
            monitor.shutdownNow();
            http.stop();
            backend.close();
            evidence.close();
            hz.shutdown();
        }

        /** Simulated crash: no deregistration, HTTP and Hazelcast member gone at once. */
        public void crash() {
            monitor.shutdownNow();
            http.stop();
            hz.getLifecycleService().terminate();
            evidence.close();
        }
    }

    public static void main(String[] args) throws Exception {
        SearchClusterSettings settings = SearchClusterSettings.fromEnvironment();
        HazelcastInstance hz = Hazelcast.newHazelcastInstance(HazelcastConfigs.member(settings.clusterName(),
                settings.workerId(), settings.hazelcastPort(), settings.publicAddress(), settings.members(), true));
        Running running = start(settings, hz);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            try {
                running.close();
            } catch (Exception ignored) {
                // shutting down
            }
        }));
    }

    public static Running start(SearchClusterSettings settings, HazelcastInstance hz) throws Exception {
        SearchEvidence evidence = new SearchEvidence(settings.evidenceDir(), settings.workerId(), settings.design());
        SearchBackend backend;
        ShardReplica replica = null;
        if (settings.design().equals("A")) {
            replica = new ShardReplica(hz, settings, evidence).start();
            backend = replica;
        } else {
            backend = new MemoryBackend(hz, settings.queryTimeout());
        }
        SearchController controller = new SearchController(backend, settings.workerId(), evidence);
        ShardReplica shards = replica;
        Path requestsFile = settings.evidenceDir().resolve(settings.workerId() + "-search-requests.csv");

        Javalin app = App.start(settings.port(), controller, settings.maxThreads(), http -> {
            http.get("/search/cluster/status", ctx -> Http.json(ctx, status(settings, hz, backend, shards)));
            http.get("/search/evidence", ctx -> {
                evidence.flush();
                ctx.contentType("text/csv; charset=utf-8");
                ctx.result(Files.isRegularFile(requestsFile) ? Files.newInputStream(requestsFile)
                        : new java.io.ByteArrayInputStream(new byte[0]));
            });
            if (shards != null) {
                http.get("/index/snapshots/{shard}/{version}", ctx -> {
                    int shard = Integer.parseInt(ctx.pathParam("shard"));
                    long version = Long.parseLong(ctx.pathParam("version"));
                    Path file = shards.snapshotFile(shard, version);
                    if (file == null) {
                        Http.error(ctx, HttpStatus.NOT_FOUND,
                                ApiError.notFound("shard " + shard + " v" + version + " not held by this replica"));
                        return;
                    }
                    ctx.contentType("application/vnd.sqlite3");
                    ctx.header("Content-Length", Long.toString(Files.size(file)));
                    ctx.result(Files.newInputStream(file));
                });
            }
        });

        ScheduledExecutorService monitor = readinessMonitor(backend, evidence, settings.workerId());
        ConsulRegistration consul = new ConsulRegistration(settings, evidence).start();
        evidence.event("started", "design=" + settings.design() + " url=" + settings.advertisedUrl()
                + " hazelcast=" + hz.getCluster().getLocalMember().getAddress());
        System.out.printf("[SEARCH] cluster mode, design %s: worker %s on %s, Hazelcast members %s, Consul %s%n",
                settings.design(), settings.workerId(), settings.advertisedUrl(), settings.members(),
                settings.consulUrl().isBlank() ? "disabled" : settings.consulUrl());
        return new Running(hz, backend, app, consul, evidence, monitor);
    }

    /** Records every readiness change of this replica (with its reason) in the evidence. */
    private static ScheduledExecutorService readinessMonitor(SearchBackend backend, SearchEvidence evidence,
                                                             String worker) {
        ScheduledExecutorService monitor = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "readiness-" + worker);
            t.setDaemon(true);
            return t;
        });
        Boolean[] last = {null};
        monitor.scheduleAtFixedRate(() -> {
            SearchBackend.Readiness r = backend.readiness();
            if (last[0] == null || last[0] != r.ready()) {
                last[0] = r.ready();
                evidence.event(r.ready() ? "ready" : "not_ready", r.reason());
                System.out.printf("[SEARCH] %s %s: %s%n", worker, r.ready() ? "READY" : "NOT READY", r.reason());
            }
        }, 0, 250, TimeUnit.MILLISECONDS);
        return monitor;
    }

    private static Map<String, Object> status(SearchClusterSettings settings, HazelcastInstance hz,
                                              SearchBackend backend, ShardReplica shards) {
        List<String> members = new ArrayList<>();
        for (Member m : hz.getCluster().getMembers()) {
            members.add(MemoryIndex.memberName(m) + (m.isLiteMember() ? " (lite)" : "") + "@" + m.getAddress());
        }
        SearchBackend.Readiness r = backend.readiness();
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("worker", settings.workerId());
        body.put("design", settings.design());
        body.put("url", settings.advertisedUrl());
        body.put("hazelcast_member", hz.getCluster().getLocalMember().getAddress().toString());
        body.put("cluster_members", members);
        body.put("ready", r.ready());
        body.put("reason", r.reason());
        body.put("readiness", r.details());
        if (shards != null) {
            body.put("loaded_versions", shards.loadedVersions());
        }
        body.put("consul", settings.consulUrl().isBlank() ? "disabled" : settings.consulUrl());
        body.put("threads", settings.maxThreads());
        return body;
    }
}
