package com.zcj.ingestion.tools;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.map.IMap;
import com.zcj.common.RecordFile;
import com.zcj.common.cluster.BookPublication;
import com.zcj.common.cluster.DocumentRecord;
import com.zcj.common.cluster.Ingest;
import com.zcj.common.cluster.IngestTask;
import com.zcj.common.cluster.Shards;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Ingestion benchmark of the cluster (and, with {@code --until indexed}, of the whole
 * pipeline ingestion → indexing → publication).
 *
 * <pre>
 *   deploy/ingest-tool.sh IngestBenchmark --run-id ING-2n-r1 --cluster zcj-lab-A --members 10.0.0.11:5701 \
 *        --first-id 200000 --books 200 --workers http://10.0.0.11:7001,http://10.0.0.12:7001 \
 *        [--until confirmed|indexed] [--timeout 900] [--out docs/benchmarks/stage3] [--note "..."]
 * </pre>
 *
 * Definitions (section 4.2 of the statement):
 * <ul>
 *   <li><b>completion point</b> of a document: its {@code DocumentRecord} exists in
 *       {@code ingest-documents}, i.e. it is stored and verified on {@code INGEST_REPLICAS}
 *       nodes and its indexing task is about to be enqueued;</li>
 *   <li><b>ingestion throughput</b>: confirmed documents / (last confirmation − first submission);</li>
 *   <li><b>pipeline latency</b> of a book ({@code --until indexed}): publication by the indexer
 *       ({@code index-published-books}) − submission of its ingestion task.</li>
 * </ul>
 * Use ids that were never ingested in the cluster (another {@code --first-id}) or a new cluster.
 * Writes {@code <out>/<run>/ingestion-books.csv}, {@code ingestion-summary.csv} and
 * {@code ingestion-resources.csv} (status of every worker once per second).
 */
public final class IngestBenchmark {

    public static void main(String[] argv) throws Exception {
        System.exit(run(argv) ? 0 : 1);
    }

    public static boolean run(String[] argv) throws Exception {
        Args args = new Args(argv);
        String runId = args.get("run-id", "ing-" + Instant.now().toString().replace(':', '-'));
        int firstId = args.getInt("first-id", 200_000);
        int count = args.getInt("books", 200);
        boolean untilIndexed = args.get("until", "confirmed").equals("indexed");
        List<String> workers = ClusterClient.split(args.get("workers", ""));
        Duration timeout = Duration.ofSeconds(args.getInt("timeout", 900));
        Path out = Path.of(args.get("out", "docs/benchmarks/stage3")).resolve(runId);
        Files.createDirectories(out);

        HazelcastInstance hz = ClusterClient.connect(args);
        HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(3)).build();
        try {
            IMap<Integer, DocumentRecord> documents = hz.getMap(Ingest.DOCUMENTS_MAP);
            IMap<Integer, BookPublication> published = hz.getMap(Shards.PUBLISHED_BOOKS_MAP);
            IMap<Integer, String> deadLetter = hz.getMap(Ingest.DEAD_LETTER_MAP);
            List<Integer> books = new ArrayList<>();
            for (int i = 0; i < count; i++) {
                books.add(firstId + i);
            }
            for (int id : books) {
                if (documents.containsKey(id)) {
                    throw new IllegalStateException("book " + id + " is already ingested in this cluster: use another "
                            + "--first-id or a new cluster");
                }
            }

            AtomicBoolean sampling = new AtomicBoolean(true);
            Path resources = out.resolve("ingestion-resources.csv");
            Files.deleteIfExists(resources);
            RecordFile.append(resources, "run_id,worker_url,timestamp,process_cpu_load,system_cpu_load,heap_used_mb,"
                    + "heap_max_mb,queued,in_flight,confirmed_documents,downloaded_by_worker,replicas_stored_for_others");
            Thread sampler = new Thread(() -> {
                while (sampling.get()) {
                    for (String url : workers) {
                        sample(http, url, runId, resources);
                    }
                    sleep(1000);
                }
            }, "ingest-sampler");
            sampler.setDaemon(true);
            sampler.start();

            String origin = "benchmark:" + runId;
            Map<Integer, IngestTask> tasks = new HashMap<>();
            Map<Integer, Long> submittedAt = new HashMap<>();
            IMap<Integer, String> requested = hz.getMap(Ingest.REQUESTED_MAP);
            long start = System.currentTimeMillis();
            for (int id : books) {
                IngestTask task = IngestTask.create(id, origin);
                if (requested.putIfAbsent(id, task.taskId()) != null) {
                    continue;   // already queued by someone else
                }
                tasks.put(id, task);
                submittedAt.put(id, System.currentTimeMillis());
                hz.<IngestTask>getQueue(Ingest.TASK_QUEUE).offer(task);
            }
            System.out.printf("[INGEST-BENCH] %s: %d tasks submitted in %d ms%n", runId, tasks.size(),
                    System.currentTimeMillis() - start);

            Map<Integer, Long> confirmedSeen = new TreeMap<>();
            Map<Integer, DocumentRecord> confirmed = new TreeMap<>();
            Map<Integer, Long> publishedSeen = new TreeMap<>();
            Map<Integer, BookPublication> publications = new TreeMap<>();
            long deadline = start + timeout.toMillis();
            int last = -1;
            while (System.currentTimeMillis() < deadline) {
                Set<Integer> pending = new HashSet<>(books);
                pending.removeAll(confirmed.keySet());
                pending.removeAll(deadLetter.keySet());
                if (!pending.isEmpty()) {
                    long now = System.currentTimeMillis();
                    documents.getAll(pending).forEach((id, r) -> {
                        confirmed.put(id, r);
                        confirmedSeen.put(id, now);
                    });
                }
                if (untilIndexed) {
                    Set<Integer> notPublished = new HashSet<>(confirmed.keySet());
                    notPublished.removeAll(publications.keySet());
                    if (!notPublished.isEmpty()) {
                        long now = System.currentTimeMillis();
                        published.getAll(notPublished).forEach((id, p) -> {
                            publications.put(id, p);
                            publishedSeen.put(id, now);
                        });
                    }
                }
                int done = untilIndexed ? publications.size() : confirmed.size();
                if (done != last) {
                    last = done;
                    System.out.printf("[INGEST-BENCH] %d/%d confirmed%s%n", confirmed.size(), books.size(),
                            untilIndexed ? ", " + publications.size() + " published" : "");
                }
                if (done >= books.size() - countDead(deadLetter, books)) {
                    break;
                }
                sleep(100);
            }
            sampling.set(false);

            // Raw results per book
            Path booksCsv = out.resolve("ingestion-books.csv");
            Files.deleteIfExists(booksCsv);
            RecordFile.append(booksCsv, "run_id,book_id,task_id,submitted_at,confirmed_at,observed_confirmed_at,"
                    + "ingest_latency_ms,ingested_by,holders,body_sha256,published_at,published_by,pipeline_latency_ms,"
                    + "dead_letter");
            List<Long> ingestLatency = new ArrayList<>();
            List<Long> pipelineLatency = new ArrayList<>();
            Map<String, Integer> perWorker = new TreeMap<>();
            Map<String, Integer> copiesPerWorker = new TreeMap<>();
            long lastConfirmed = start;
            long lastPublished = start;
            for (int id : books) {
                DocumentRecord r = confirmed.get(id);
                BookPublication p = publications.get(id);
                Long sub = submittedAt.get(id);
                long ingestMs = r == null || sub == null ? -1 : r.confirmedAt() - sub;
                long pipeMs = p == null || sub == null ? -1 : p.publishedAt() - sub;
                if (r != null) {
                    ingestLatency.add(ingestMs);
                    perWorker.merge(r.ingestedBy(), 1, Integer::sum);
                    r.holders().forEach(h -> copiesPerWorker.merge(h.worker(), 1, Integer::sum));
                    lastConfirmed = Math.max(lastConfirmed, r.confirmedAt());
                }
                if (p != null) {
                    pipelineLatency.add(pipeMs);
                    lastPublished = Math.max(lastPublished, p.publishedAt());
                }
                RecordFile.append(booksCsv, String.join(",", runId, Integer.toString(id),
                        tasks.containsKey(id) ? tasks.get(id).taskId() : "",
                        sub == null ? "" : Long.toString(sub),
                        r == null ? "" : Long.toString(r.confirmedAt()),
                        confirmedSeen.containsKey(id) ? Long.toString(confirmedSeen.get(id)) : "",
                        Long.toString(ingestMs), r == null ? "" : r.ingestedBy(),
                        r == null ? "" : String.join(" ", r.holders().stream().map(DocumentRecord.Holder::worker).toList()),
                        r == null ? "" : r.bodySha256(),
                        p == null ? "" : Long.toString(p.publishedAt()), p == null ? "" : p.worker(),
                        Long.toString(pipeMs), deadLetter.containsKey(id) ? clean(deadLetter.get(id)) : ""));
            }

            double ingestSeconds = (lastConfirmed - start) / 1000.0;
            double pipelineSeconds = (lastPublished - start) / 1000.0;
            Path summary = out.resolve("ingestion-summary.csv");
            Files.deleteIfExists(summary);
            RecordFile.append(summary, "run_id,books,confirmed,dead_letters,ingest_seconds,docs_per_second,"
                    + "ingest_latency_mean_ms,ingest_latency_p95_ms,ingest_latency_max_ms,published,pipeline_seconds,"
                    + "pipeline_docs_per_second,pipeline_latency_mean_ms,pipeline_latency_p95_ms,pipeline_latency_max_ms,"
                    + "downloaded_per_worker,copies_per_worker,note");
            String row = String.join(",", runId, Integer.toString(books.size()), Integer.toString(confirmed.size()),
                    Integer.toString(countDead(deadLetter, books)), fmt(ingestSeconds),
                    fmt(ingestSeconds > 0 ? confirmed.size() / ingestSeconds : 0),
                    fmt(mean(ingestLatency)), Long.toString(pct(ingestLatency, 95)), Long.toString(pct(ingestLatency, 100)),
                    Integer.toString(publications.size()), untilIndexed ? fmt(pipelineSeconds) : "",
                    untilIndexed && pipelineSeconds > 0 ? fmt(publications.size() / pipelineSeconds) : "",
                    untilIndexed ? fmt(mean(pipelineLatency)) : "", untilIndexed ? Long.toString(pct(pipelineLatency, 95)) : "",
                    untilIndexed ? Long.toString(pct(pipelineLatency, 100)) : "",
                    clean(perWorker.toString()), clean(copiesPerWorker.toString()), clean(args.get("note", "")));
            RecordFile.append(summary, row);
            System.out.printf("[INGEST-BENCH] %s: %d/%d confirmed in %.1f s = %.1f docs/s (latency mean %.0f ms, p95 %d ms); "
                            + "downloaded per worker %s; copies per worker %s%s%n", runId, confirmed.size(), books.size(),
                    ingestSeconds, ingestSeconds > 0 ? confirmed.size() / ingestSeconds : 0, mean(ingestLatency),
                    pct(ingestLatency, 95), perWorker, copiesPerWorker,
                    untilIndexed ? String.format("; %d published in %.1f s (pipeline latency p95 %d ms)",
                            publications.size(), pipelineSeconds, pct(pipelineLatency, 95)) : "");
            System.out.printf("[INGEST-BENCH] results in %s%n", out.toAbsolutePath());
            int target = books.size() - countDead(deadLetter, books);
            return (untilIndexed ? publications.size() : confirmed.size()) >= target;
        } finally {
            hz.shutdown();
        }
    }

    private static int countDead(IMap<Integer, String> deadLetter, List<Integer> books) {
        int n = 0;
        for (int id : books) {
            if (deadLetter.containsKey(id)) {
                n++;
            }
        }
        return n;
    }

    private static void sample(HttpClient http, String url, String runId, Path file) {
        try {
            HttpResponse<String> r = http.send(HttpRequest.newBuilder(URI.create(url + "/ingest/cluster/status"))
                    .timeout(Duration.ofSeconds(2)).GET().build(), HttpResponse.BodyHandlers.ofString());
            JsonObject s = JsonParser.parseString(r.body()).getAsJsonObject();
            JsonObject res = s.getAsJsonObject("resources");
            JsonObject mine = s.getAsJsonObject("this_worker");
            RecordFile.append(file, String.join(",", runId, url, Long.toString(System.currentTimeMillis()),
                    res.has("process_cpu_load") ? res.get("process_cpu_load").getAsString() : "",
                    res.has("system_cpu_load") ? res.get("system_cpu_load").getAsString() : "",
                    res.get("heap_used_mb").getAsString(), res.get("heap_max_mb").getAsString(),
                    s.get("queued").getAsString(), s.get("in_flight").getAsString(),
                    s.get("confirmed_documents").getAsString(), mine.get("downloaded").getAsString(),
                    mine.get("replicas_stored_for_others").getAsString()));
        } catch (Exception e) {
            try {
                RecordFile.append(file, String.join(",", runId, url, Long.toString(System.currentTimeMillis()),
                        "unreachable", "", "", "", "", "", "", "", ""));
            } catch (Exception ignored) {
                // nothing else to do
            }
        }
    }

    static double mean(List<Long> values) {
        return values.isEmpty() ? 0 : values.stream().mapToLong(Long::longValue).average().orElse(0);
    }

    static long pct(List<Long> values, int p) {
        if (values.isEmpty()) {
            return 0;
        }
        List<Long> sorted = new ArrayList<>(values);
        sorted.sort(null);
        int index = (int) Math.ceil(p / 100.0 * sorted.size()) - 1;
        return sorted.get(Math.max(0, Math.min(sorted.size() - 1, index)));
    }

    private static String fmt(double v) {
        return String.format(java.util.Locale.ROOT, "%.2f", v);
    }

    private static String clean(String v) {
        return v.replace(',', ';').replace('\n', ' ');
    }

    private static void sleep(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
