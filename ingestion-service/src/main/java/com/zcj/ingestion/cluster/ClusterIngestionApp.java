package com.zcj.ingestion.cluster;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.hazelcast.config.Config;
import com.hazelcast.core.Hazelcast;
import com.hazelcast.core.HazelcastInstance;
import com.zcj.common.ApiError;
import com.zcj.common.Datalake;
import com.zcj.common.Http;
import com.zcj.common.cluster.DocumentRecord;
import com.zcj.common.cluster.DocumentReplicas;
import com.zcj.common.cluster.HazelcastConfigs;
import com.zcj.common.cluster.Ingest;
import com.zcj.ingestion.App;
import com.zcj.ingestion.BookSource;
import com.zcj.ingestion.IngestionController;
import com.zcj.ingestion.IngestionService;
import io.javalin.Javalin;
import io.javalin.http.HttpStatus;

import java.lang.management.ManagementFactory;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Ingestion Service in cluster mode ({@code INGESTION_MODE=cluster}): a Hazelcast member of
 * the same cluster as the indexers and the search replicas (a <b>lite member</b> by default:
 * it stores no partition) plus an {@link IngestionWorker}.
 *
 * <pre>
 *   POST /ingest/cluster/submit/{book_id}        enqueue one book (any worker; ?force=true re-requests indexing)
 *   POST /ingest/cluster/submit?from=A&amp;to=B   enqueue a range of books
 *   GET  /ingest/cluster/status                  worker, live workers, queue, in flight, documents, counters
 *   GET  /ingest/cluster/documents/{book_id}     the DocumentRecord of a book (checksums, holders)
 *   GET  /ingest/evidence                        CSV of the tasks executed by this worker
 *   PUT  /documents/{book_id}                    internal: store a replica sent by another worker
 *   GET  /documents/{book_id}/header|body        internal: serve a stored copy (indexers, repair)
 *   POST /ingest/{book_id}, GET /ingest/status/{book_id}, GET /ingest/list   Stage 2 API, local
 * </pre>
 * The internal endpoints are for the cluster only; the public gateway does not expose them.
 */
public final class ClusterIngestionApp {

    private ClusterIngestionApp() {
    }

    /** Everything a running worker holds, so tests can start and stop several in one JVM. */
    public record Running(HazelcastInstance hz, IngestionWorker worker, Javalin http, IngestTaskQueue queue)
            implements AutoCloseable {
        @Override
        public void close() throws Exception {
            worker.close();
            http.stop();
            hz.shutdown();
        }

        /** Simulated crash: no clean release, HTTP and Hazelcast member gone at once. */
        public void crash() {
            worker.halt();
            http.stop();
            hz.getLifecycleService().terminate();
        }
    }

    public static void main(String[] args) throws Exception {
        IngestionClusterSettings settings = IngestionClusterSettings.fromEnvironment();
        Running running = start(settings, Hazelcast.newHazelcastInstance(memberConfig(settings)),
                App.sourceFromConfig());
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            try {
                running.close();
            } catch (Exception ignored) {
                // shutting down
            }
        }));
    }

    /** Same cluster configuration as the indexers and search replicas ({@link HazelcastConfigs}). */
    public static Config memberConfig(IngestionClusterSettings settings) {
        Config config = HazelcastConfigs.member(settings.clusterName(), settings.workerId(), settings.hazelcastPort(),
                settings.publicAddress(), settings.members(), settings.liteMember());
        config.getMemberAttributeConfig().setAttribute("role", "ingestion");
        return config;
    }

    public static Running start(IngestionClusterSettings settings, HazelcastInstance hz, BookSource source)
            throws Exception {
        IngestionService service = new IngestionService(new Datalake(settings.datalakePath()), source);
        IngestTaskQueue queue = new IngestTaskQueue(hz, settings.workerId(), settings.taskLease(),
                settings.maxAttempts());
        IngestEvidence evidence = new IngestEvidence(settings.evidenceDir(), settings.workerId());
        IngestionWorker worker = new IngestionWorker(hz, settings, service, queue, evidence);
        Map<Integer, DocumentRecord> documents = hz.getMap(Ingest.DOCUMENTS_MAP);

        Javalin app = Http.create("ingestion-service");

        // Stage 2 API (local, still useful to test one worker)
        IngestionController controller = new IngestionController(service);
        app.post("/ingest/{book_id}", controller::ingest);
        app.get("/ingest/status/{book_id}", controller::status);
        app.get("/ingest/list", controller::list);

        // Stage 3: submit work to the cluster from any worker
        app.post("/ingest/cluster/submit/{book_id}", ctx -> {
            int bookId = parseBookId(ctx.pathParam("book_id"));
            boolean force = Boolean.parseBoolean(ctx.queryParam("force"));
            Http.json(ctx, queue.submit(bookId, settings.workerId(), force));
        });
        app.post("/ingest/cluster/submit", ctx -> {
            int from = parseBookId(ctx.queryParam("from"));
            int to = parseBookId(ctx.queryParam("to"));
            if (to < from || to - from >= 100_000) {
                throw new IllegalArgumentException("to must be >= from and the range at most 100000 books");
            }
            Map<String, Integer> counts = new LinkedHashMap<>();
            List<IngestTaskQueue.Submitted> tasks = new ArrayList<>();
            for (int id = from; id <= to; id++) {
                IngestTaskQueue.Submitted s = queue.submit(id, settings.workerId(), false);
                counts.merge(s.status(), 1, Integer::sum);
                if (tasks.size() < 20) {
                    tasks.add(s);
                }
            }
            Map<String, Object> body = new LinkedHashMap<>();
            body.put("from", from);
            body.put("to", to);
            body.put("counts", counts);
            body.put("first_tasks", tasks);
            Http.json(ctx, body);
        });
        app.get("/ingest/cluster/status", ctx -> {
            Map<String, Object> body = new LinkedHashMap<>();
            body.put("worker", settings.workerId());
            body.put("url", settings.advertisedUrl());
            body.put("hazelcast_member", hz.getCluster().getLocalMember().getAddress().toString());
            body.put("lite_member", hz.getCluster().getLocalMember().isLiteMember());
            body.put("cluster_members", hz.getCluster().getMembers().size());
            body.put("live_ingestion_workers", worker.liveWorkers());
            body.put("replicas", settings.replicas());
            body.put("threads", settings.threads());
            body.put("queued", queue.queued());
            body.put("in_flight", queue.inFlight());
            body.put("dead_letters", queue.deadLetters());
            body.put("confirmed_documents", documents.size());
            body.put("this_worker", worker.counters());
            body.put("resources", resources());
            Http.json(ctx, body);
        });
        app.get("/ingest/cluster/documents/{book_id}", ctx -> {
            DocumentRecord record = documents.get(parseBookId(ctx.pathParam("book_id")));
            if (record == null) {
                Http.error(ctx, HttpStatus.NOT_FOUND, ApiError.notFound("book not confirmed by ingestion"));
            } else {
                Http.json(ctx, record);
            }
        });
        app.get("/ingest/evidence", ctx -> {
            ctx.contentType("text/csv; charset=utf-8");
            ctx.result(Files.isRegularFile(evidence.file()) ? Files.newInputStream(evidence.file())
                    : new java.io.ByteArrayInputStream(new byte[0]));
        });

        // Internal: document replicas
        app.put("/documents/{book_id}", ctx -> {
            int bookId = parseBookId(ctx.pathParam("book_id"));
            JsonObject body = JsonParser.parseString(ctx.body()).getAsJsonObject();
            worker.storeReplica(bookId, body.get("header").getAsString(), body.get("body").getAsString(),
                    body.get("header_sha256").getAsString(), body.get("body_sha256").getAsString());
            Map<String, Object> answer = new LinkedHashMap<>();
            answer.put("book_id", bookId);
            answer.put("stored_by", settings.workerId());
            Http.json(ctx, answer);
        });
        app.get("/documents/{book_id}/{part}", ctx -> {
            int bookId = parseBookId(ctx.pathParam("book_id"));
            String part = ctx.pathParam("part");
            if (!part.equals("header") && !part.equals("body")) {
                throw new IllegalArgumentException("part must be header or body");
            }
            var stored = DocumentReplicas.readLocal(service.datalake(), bookId);
            if (stored.isEmpty()) {
                Http.error(ctx, HttpStatus.NOT_FOUND, ApiError.notFound("book " + bookId + " not stored on "
                        + settings.workerId()));
                return;
            }
            ctx.contentType("text/plain; charset=utf-8");
            ctx.header("X-Served-By", settings.workerId());
            ctx.result(part.equals("header") ? stored.get().header() : stored.get().body());
        });

        app.start(settings.port());
        worker.start();
        System.out.printf("[INGESTION] cluster mode: worker %s on %s, %d threads, %d replicas, %s member, "
                        + "source %s, Hazelcast members %s%n", settings.workerId(), settings.advertisedUrl(),
                settings.threads(), settings.replicas(), settings.liteMember() ? "lite" : "data",
                source.describe(), settings.members());
        return new Running(hz, worker, app, queue);
    }

    static int parseBookId(String value) {
        if (value == null) {
            throw new IllegalArgumentException("book id is required");
        }
        try {
            int id = Integer.parseInt(value.trim());
            if (id <= 0) {
                throw new IllegalArgumentException("book id must be positive");
            }
            return id;
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("book id must be an integer: " + value);
        }
    }

    static Map<String, Object> resources() {
        Map<String, Object> r = new LinkedHashMap<>();
        if (ManagementFactory.getOperatingSystemMXBean() instanceof com.sun.management.OperatingSystemMXBean os) {
            r.put("process_cpu_load", os.getProcessCpuLoad());
            r.put("system_cpu_load", os.getCpuLoad());
        }
        Runtime rt = Runtime.getRuntime();
        r.put("available_processors", rt.availableProcessors());
        r.put("heap_used_mb", (rt.totalMemory() - rt.freeMemory()) / (1024 * 1024));
        r.put("heap_max_mb", rt.maxMemory() / (1024 * 1024));
        return r;
    }
}
