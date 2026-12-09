package com.zcj.ingestion.cluster;

import com.google.gson.JsonObject;
import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.map.IMap;
import com.zcj.common.GutenbergBook;
import com.zcj.common.Json;
import com.zcj.common.cluster.DocumentRecord;
import com.zcj.common.cluster.DocumentReplicas;
import com.zcj.common.cluster.Ingest;
import com.zcj.common.cluster.IngestInFlight;
import com.zcj.common.cluster.IndexTask;
import com.zcj.common.cluster.Shards;
import com.zcj.ingestion.IngestionException;
import com.zcj.ingestion.IngestionService;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;

/**
 * The work of one ingestion worker in cluster mode.
 *
 * <h2>Life of a task</h2>
 * <ol>
 *   <li>take it from {@code ingest-tasks} (in-flight record with a deadline, one transaction);</li>
 *   <li>download the book from the source and store it in the local datalake (body first,
 *       header last, atomic renames: the Stage 2 completion rule);</li>
 *   <li>replicate it to {@code INGEST_REPLICAS - 1} other live ingestion workers
 *       ({@code PUT /documents/{id}}); each one verifies both checksums before storing it;</li>
 *   <li><b>confirm</b> it: {@code ingest-documents[book] = DocumentRecord(checksums, holders)}.
 *       From now on any node can read it ({@link DocumentReplicas});</li>
 *   <li>enqueue its indexing task in the queue of its shard (contract of indexing.md);</li>
 *   <li>write the evidence line and acknowledge the task.</li>
 * </ol>
 * A crash before step 4 leaves the task in flight: its lease expires and another worker
 * repeats it. A crash between 4 and 6 is repaired by the repeated delivery, which finds the
 * document confirmed and only enqueues the indexing task again (indexing a book twice is
 * idempotent). An indexer therefore never receives a task for a document that is not stored.
 *
 * <h2>Replica placement</h2>
 * Rendezvous hashing over the live workers ({@code ingest-workers}): for each book the
 * candidates are ordered by {@code hash(book, worker)}, so copies are spread evenly and the
 * same book always prefers the same nodes. If fewer workers are alive than
 * {@code INGEST_REPLICAS}, the document is confirmed with every live worker (degraded) and
 * the repair loop adds copies when workers come back.
 *
 * <h2>Repair</h2>
 * Every {@code REPAIR_PERIOD}, for the documents this worker holds whose live copies are fewer
 * than required, the first live holder copies them to another live worker and updates the
 * record with a compare-and-set. This restores the replication after a node is lost.
 */
public class IngestionWorker implements AutoCloseable {

    static final Duration POLL_WAIT = Duration.ofSeconds(1);
    static final Duration REPAIR_PERIOD = Duration.ofSeconds(10);
    static final Duration HTTP_TIMEOUT = Duration.ofSeconds(20);

    private final HazelcastInstance hz;
    private final IngestionClusterSettings settings;
    private final IngestionService service;
    private final IngestTaskQueue queue;
    private final IngestEvidence evidence;
    private final IMap<Integer, DocumentRecord> documents;
    private final IMap<String, String> workers;
    private final HttpClient http = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(3)).version(HttpClient.Version.HTTP_1_1).build();

    private final ExecutorService loops;
    private final ScheduledExecutorService timers = Executors.newScheduledThreadPool(2, r -> {
        Thread t = new Thread(r, "ingestion-timers");
        t.setDaemon(true);
        return t;
    });
    private final AtomicBoolean running = new AtomicBoolean(false);
    private final AtomicLong downloaded = new AtomicLong();
    private final AtomicLong repeated = new AtomicLong();
    private final AtomicLong failed = new AtomicLong();
    private final AtomicLong replicasStored = new AtomicLong();
    private final AtomicLong repaired = new AtomicLong();

    public IngestionWorker(HazelcastInstance hz, IngestionClusterSettings settings, IngestionService service,
                           IngestTaskQueue queue, IngestEvidence evidence) {
        this.hz = hz;
        this.settings = settings;
        this.service = service;
        this.queue = queue;
        this.evidence = evidence;
        this.documents = hz.getMap(Ingest.DOCUMENTS_MAP);
        this.workers = hz.getMap(Ingest.WORKERS_MAP);
        this.loops = Executors.newFixedThreadPool(settings.threads(), r -> {
            Thread t = new Thread(r, "ingestion-loop");
            t.setDaemon(true);
            return t;
        });
    }

    public void start() {
        running.set(true);
        long beat = Math.max(500, settings.workerTtl().toMillis() / 3);
        timers.scheduleAtFixedRate(guard("heartbeat", this::heartbeat), 0, beat, TimeUnit.MILLISECONDS);
        timers.scheduleAtFixedRate(guard("reaper", queue::requeueExpired), 5, 5, TimeUnit.SECONDS);
        timers.scheduleAtFixedRate(guard("repair", this::repair), REPAIR_PERIOD.toMillis(),
                REPAIR_PERIOD.toMillis(), TimeUnit.MILLISECONDS);
        for (int i = 0; i < settings.threads(); i++) {
            loops.submit(this::loop);
        }
    }

    private Runnable guard(String name, Runnable task) {
        return () -> {
            try {
                task.run();
            } catch (Exception e) {
                if (running.get()) {
                    System.out.printf("[INGESTION] %s failed: %s%n", name, e);
                }
            }
        };
    }

    void heartbeat() {
        workers.put(settings.workerId(), settings.advertisedUrl(), settings.workerTtl().toMillis(),
                TimeUnit.MILLISECONDS);
    }

    private void loop() {
        while (running.get()) {
            try {
                Optional<IngestInFlight> task = queue.take(POLL_WAIT);
                if (task.isPresent()) {
                    process(task.get());
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            } catch (Exception e) {
                if (!running.get()) {
                    return;
                }
                System.out.printf("[INGESTION] loop error: %s%n", e);
                sleep(1000);
            }
        }
    }

    /** Executes one task; never throws for a failure of the book itself. */
    void process(IngestInFlight task) throws IOException {
        int bookId = task.task().bookId();
        DocumentRecord confirmed = documents.get(bookId);
        if (confirmed != null) {
            // Repeated delivery (crash after the confirmation, or a forced submit): the
            // document is already stored and replicated, only make sure it is indexed.
            String indexTask = enqueueIndexing(bookId);
            evidence.record(task, "already_confirmed", confirmed.storedAt(), confirmed.confirmedAt(),
                    confirmed.holders().size(), holderIds(confirmed.holders()), confirmed.bodySha256(), indexTask, "");
            queue.acknowledge(task);
            repeated.incrementAndGet();
            return;
        }
        long start = System.currentTimeMillis();
        GutenbergBook.Parts parts;
        try {
            service.ingest(bookId);
            parts = DocumentReplicas.readLocal(service.datalake(), bookId)
                    .orElseThrow(() -> new IOException("book " + bookId + " not found after storing it"));
        } catch (IngestionException e) {
            failed.incrementAndGet();
            boolean permanent = e.kind() == IngestionException.Kind.NOT_FOUND
                    || e.kind() == IngestionException.Kind.INVALID_BOOK;
            evidence.record(task, "failed", 0, 0, 0, "", null, null, e.kind().code() + ": " + e.getMessage());
            System.out.printf("[INGESTION] book %d failed on attempt %d (%s): %s%n", bookId,
                    task.task().attempt(), e.kind().code(), e.getMessage());
            if (permanent) {
                queue.fail(task, e.kind().code() + ": " + e.getMessage());
            } else {
                queue.retry(task, e.getMessage());
            }
            return;
        } catch (IOException e) {
            failed.incrementAndGet();
            evidence.record(task, "failed", 0, 0, 0, "", null, null, "storage: " + e.getMessage());
            queue.retry(task, e.getMessage());
            return;
        }
        long storedAt = System.currentTimeMillis();
        String headerSha = DocumentReplicas.sha256(parts.header());
        String bodySha = DocumentReplicas.sha256(parts.body());

        List<DocumentRecord.Holder> holders = new ArrayList<>();
        holders.add(new DocumentRecord.Holder(settings.workerId(), settings.advertisedUrl()));
        Map<String, String> live = liveWorkers();
        int required = Math.min(settings.replicas(), Math.max(1, live.size()));
        for (Map.Entry<String, String> candidate : candidates(bookId, live)) {
            if (holders.size() >= required) {
                break;
            }
            if (sendReplica(candidate.getValue(), bookId, parts, headerSha, bodySha)) {
                holders.add(new DocumentRecord.Holder(candidate.getKey(), candidate.getValue()));
            }
        }
        if (holders.size() < required) {
            failed.incrementAndGet();
            String reason = "only " + holders.size() + " of " + required + " copies could be stored";
            evidence.record(task, "failed", storedAt, 0, holders.size(), holderIds(holders), bodySha, null, reason);
            queue.retry(task, reason);
            return;
        }
        long confirmedAt = System.currentTimeMillis();
        DocumentRecord record = new DocumentRecord(bookId, headerSha, bodySha,
                parts.body().getBytes(StandardCharsets.UTF_8).length, task.task().taskId(), settings.workerId(),
                storedAt, confirmedAt, holders);
        documents.put(bookId, record);                       // completion point
        String indexTask = enqueueIndexing(bookId);          // only now can an indexer get it
        evidence.record(task, "downloaded", storedAt, confirmedAt, holders.size(), holderIds(holders), bodySha,
                indexTask, holders.size() < settings.replicas()
                        ? "degraded: " + live.size() + " live workers" : "");
        queue.acknowledge(task);
        downloaded.incrementAndGet();
        System.out.printf("[INGESTION] book %d confirmed in %d ms, copies on %s, index task %s%n", bookId,
                confirmedAt - start, holderIds(holders), indexTask);
    }

    private String enqueueIndexing(int bookId) {
        IndexTask task = IndexTask.create(bookId, settings.workerId());
        hz.<IndexTask>getQueue(Shards.taskQueue(Shards.shardOf(bookId, settings.shardCount()))).offer(task);
        return task.taskId();
    }

    /** Live workers other than this one, in rendezvous order for the book. */
    static List<Map.Entry<String, String>> candidates(int bookId, Map<String, String> live, String self) {
        return live.entrySet().stream()
                .filter(e -> !e.getKey().equals(self))
                .sorted(Comparator.comparingLong((Map.Entry<String, String> e) -> rank(bookId, e.getKey()))
                        .thenComparing(Map.Entry::getKey))
                .toList();
    }

    private List<Map.Entry<String, String>> candidates(int bookId, Map<String, String> live) {
        return candidates(bookId, live, settings.workerId());
    }

    /** Rendezvous (highest random weight) rank: a mix of the book id and the worker id. */
    static long rank(int bookId, String worker) {
        long h = 0xcbf29ce484222325L;
        for (byte b : (bookId + "/" + worker).getBytes(StandardCharsets.UTF_8)) {
            h ^= b;
            h *= 0x100000001b3L;
        }
        h ^= h >>> 33;
        h *= 0xff51afd7ed558ccdL;
        h ^= h >>> 33;
        return h;
    }

    Map<String, String> liveWorkers() {
        Map<String, String> live = new java.util.TreeMap<>(workers);
        live.put(settings.workerId(), settings.advertisedUrl());
        return live;
    }

    private boolean sendReplica(String url, int bookId, GutenbergBook.Parts parts, String headerSha, String bodySha) {
        JsonObject body = new JsonObject();
        body.addProperty("header", parts.header());
        body.addProperty("body", parts.body());
        body.addProperty("header_sha256", headerSha);
        body.addProperty("body_sha256", bodySha);
        body.addProperty("from", settings.workerId());
        try {
            HttpResponse<String> response = http.send(HttpRequest.newBuilder(URI.create(url + "/documents/" + bookId))
                            .timeout(HTTP_TIMEOUT)
                            .header("Content-Type", "application/json")
                            .PUT(HttpRequest.BodyPublishers.ofString(Json.GSON.toJson(body), StandardCharsets.UTF_8))
                            .build(),
                    HttpResponse.BodyHandlers.ofString());
            if (response.statusCode() == 200) {
                return true;
            }
            System.out.printf("[INGESTION] replica of book %d on %s refused: %d %s%n", bookId, url,
                    response.statusCode(), response.body());
        } catch (IOException e) {
            System.out.printf("[INGESTION] replica of book %d on %s failed: %s%n", bookId, url, e.getMessage());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        return false;
    }

    /** Stores a copy sent by another worker after checking both checksums. */
    public void storeReplica(int bookId, String header, String body, String headerSha, String bodySha)
            throws IOException {
        if (!DocumentReplicas.sha256(header).equals(headerSha) || !DocumentReplicas.sha256(body).equals(bodySha)) {
            throw new IllegalArgumentException("checksum mismatch for book " + bookId);
        }
        service.store(bookId, new GutenbergBook.Parts(header, body));
        replicasStored.incrementAndGet();
    }

    /** Restores the number of live copies of the documents this worker holds. */
    void repair() {
        Map<String, String> live = liveWorkers();
        int required = Math.min(settings.replicas(), live.size());
        Set<String> liveIds = live.keySet();
        for (DocumentRecord record : documents.values()) {
            if (!running.get()) {
                return;
            }
            List<DocumentRecord.Holder> alive = record.liveHolders(liveIds);
            if (alive.size() >= required || alive.isEmpty()
                    || !alive.get(0).worker().equals(settings.workerId())) {
                continue;   // enough copies, nobody to copy from, or another holder repairs it
            }
            try {
                Optional<GutenbergBook.Parts> parts = DocumentReplicas.readLocal(service.datalake(), record.bookId());
                if (parts.isEmpty() || !DocumentReplicas.matches(record, parts.get())) {
                    continue;
                }
                DocumentRecord updated = record;
                for (Map.Entry<String, String> candidate : candidates(record.bookId(), live)) {
                    if (updated.liveHolders(liveIds).size() >= required) {
                        break;
                    }
                    if (!updated.heldBy(candidate.getKey()) && sendReplica(candidate.getValue(), record.bookId(),
                            parts.get(), record.headerSha256(), record.bodySha256())) {
                        updated = updated.withHolder(new DocumentRecord.Holder(candidate.getKey(), candidate.getValue()));
                    }
                }
                if (updated != record && documents.replace(record.bookId(), record, updated)) {
                    repaired.incrementAndGet();
                    System.out.printf("[INGESTION] repaired book %d: copies now on %s%n", record.bookId(),
                            holderIds(updated.liveHolders(liveIds)));
                }
            } catch (IOException e) {
                System.out.printf("[INGESTION] repair of book %d failed: %s%n", record.bookId(), e.getMessage());
            }
        }
    }

    static String holderIds(List<DocumentRecord.Holder> holders) {
        return holders.stream().map(DocumentRecord.Holder::worker).collect(Collectors.joining(" "));
    }

    public Map<String, Long> counters() {
        return Map.of("downloaded", downloaded.get(), "already_confirmed", repeated.get(),
                "failed_attempts", failed.get(), "replicas_stored_for_others", replicasStored.get(),
                "repaired", repaired.get());
    }

    private static void sleep(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /** Simulated crash: stops at once, without removing its heartbeat (the TTL expires). */
    public void halt() {
        running.set(false);
        loops.shutdownNow();
        timers.shutdownNow();
    }

    @Override
    public void close() throws InterruptedException {
        running.set(false);
        timers.shutdownNow();
        loops.shutdown();
        if (!loops.awaitTermination(POLL_WAIT.toMillis() * 5, TimeUnit.MILLISECONDS)) {
            loops.shutdownNow();
        }
        try {
            workers.remove(settings.workerId());   // clean stop: leave the pool at once
        } catch (Exception ignored) {
            // cluster already gone
        }
    }
}
