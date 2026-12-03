package com.zcj.indexing.tools;

import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.hazelcast.cluster.Member;
import com.hazelcast.core.EntryEvent;
import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.map.IMap;
import com.hazelcast.map.listener.EntryAddedListener;
import com.hazelcast.map.listener.EntryUpdatedListener;
import com.zcj.common.RecordFile;
import com.zcj.common.cluster.BookPublication;
import com.zcj.common.cluster.IndexTask;
import com.zcj.common.cluster.Shards;
import com.zcj.common.memindex.MemoryIndex;

import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Indexing benchmark of one design: enqueues the books of the corpus, waits until every
 * one is published, and measures throughput, per-book latency, index freshness and the
 * resource use of the indexers. Runs as a Hazelcast client from any computer.
 *
 * <pre>
 *   java -cp indexing-service/target/indexing-service-1.0.0.jar com.zcj.indexing.tools.IndexBenchmark \
 *        --run-id A-2idx-r1 --design A --corpus docs/benchmarks/stage3/corpus-200.csv \
 *        --members 10.0.0.11,10.0.0.12 --indexers http://10.0.0.11:7002,http://10.0.0.12:7002 \
 *        --backends "http://10.0.0.21:7003/search?q={q}&limit=5,http://10.0.0.22:7003/search?q={q}&limit=5" \
 *        --freshness-sample 20 --out docs/benchmarks/stage3
 * </pre>
 *
 * <b>Clock.</b> Every time is taken on the computer that runs the benchmark: submission,
 * observed publication (an entry event of {@code index-published-books}, received by this
 * client) and first correct search answer. Freshness and latency therefore do not depend
 * on the clocks of the cluster nodes being synchronized.
 *
 * <b>Definitions.</b>
 * <ul>
 *   <li>completed document: a book whose publication is observed (design A: the manifest
 *       points to a version that contains it; design B: its book entry was switched);</li>
 *   <li>throughput: completed books (and their postings) / time from the first submission
 *       to the last observed publication;</li>
 *   <li>latency of a book: observed publication - submission;</li>
 *   <li>freshness on a backend: first correct answer (the marker query returns exactly that
 *       book) - observed publication.</li>
 * </ul>
 *
 * Backends are URL templates with {@code {q}} (any service with the Stage 2 search
 * contract: {@code results[].book_id}), or {@code memory} for the design B index queried
 * directly through this client.
 */
public final class IndexBenchmark {

    private record Observed(long submittedAt, long observedAt, BookPublication publication) {
    }

    public static void main(String[] argv) throws Exception {
        System.exit(run(argv) ? 0 : 1);
    }

    /** Runs the benchmark; returns whether every book was published before the timeout. */
    public static boolean run(String[] argv) throws Exception {
        Args args = new Args(argv);
        String runId = args.get("run-id", "run-" + Instant.now().toString().replace(':', '-'));
        String design = args.get("design", "A");
        List<Corpus.Entry> corpus = Corpus.load(Path.of(args.required("corpus")));
        int limit = args.getInt("books", corpus.size());
        List<Corpus.Entry> books = corpus.subList(0, Math.min(limit, corpus.size()));
        int shards = args.getInt("shards", 4);
        List<String> indexers = split(args.get("indexers", ""));
        List<String> backends = split(args.get("backends", ""));
        int sampleEvery = Math.max(1, books.size() / Math.max(1, args.getInt("freshness-sample", 20)));
        Duration timeout = Duration.ofSeconds(args.getInt("timeout", 900));
        Path out = Path.of(args.get("out", "docs/benchmarks/stage3")).resolve(runId);
        Files.createDirectories(out);

        HazelcastInstance hz = ClusterClient.connect(args);
        HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(3)).build();
        try {
            IMap<Integer, BookPublication> published = hz.getMap(Shards.PUBLISHED_BOOKS_MAP);
            for (Corpus.Entry e : books) {
                if (published.containsKey(e.bookId()) && !args.flag("allow-reindex")) {
                    throw new IllegalStateException("book " + e.bookId() + " is already published in this cluster: "
                            + "prepare a corpus with another --first-id, restart the cluster, or pass --allow-reindex");
                }
            }

            // Tasks of this run and the publications observed by this client
            Map<Integer, String> taskOf = new ConcurrentHashMap<>();
            Map<Integer, Long> submittedAt = new ConcurrentHashMap<>();
            Map<Integer, Observed> observed = new ConcurrentHashMap<>();
            class Listener implements EntryAddedListener<Integer, BookPublication>,
                    EntryUpdatedListener<Integer, BookPublication> {
                @Override
                public void entryAdded(EntryEvent<Integer, BookPublication> event) {
                    record(event.getValue());
                }

                @Override
                public void entryUpdated(EntryEvent<Integer, BookPublication> event) {
                    record(event.getValue());
                }

                private void record(BookPublication p) {
                    long now = System.currentTimeMillis();
                    if (p != null && p.taskId().equals(taskOf.get(p.bookId()))) {
                        observed.putIfAbsent(p.bookId(), new Observed(submittedAt.get(p.bookId()), now, p));
                    }
                }
            }
            UUID listener = published.addEntryListener(new Listener(), true);

            // Resource sampling of the indexers, every second
            AtomicBoolean sampling = new AtomicBoolean(true);
            Path resources = out.resolve("resources.csv");
            RecordFile.append(resources, "run_id,indexer,timestamp,process_cpu_load,process_cpu_cores,"
                    + "system_cpu_load,heap_used_mb,heap_max_mb,committed_mb,owned_shards,queued_total,in_flight");
            Thread sampler = new Thread(() -> {
                while (sampling.get()) {
                    for (String url : indexers) {
                        sampleIndexer(http, url, runId, resources);
                    }
                    sleep(1000);
                }
            }, "benchmark-sampler");
            sampler.setDaemon(true);
            sampler.start();

            // Freshness probes on a sample of the books
            Map<String, Map<Integer, Long>> firstCorrect = new ConcurrentHashMap<>();
            List<Corpus.Entry> sampled = new ArrayList<>();
            for (int i = 0; i < books.size(); i += sampleEvery) {
                sampled.add(books.get(i));
            }
            MemoryIndex memory = new MemoryIndex(hz);
            List<Thread> probes = new ArrayList<>();
            AtomicBoolean probing = new AtomicBoolean(true);
            for (String backend : backends) {
                Map<Integer, Long> correct = new ConcurrentHashMap<>();
                firstCorrect.put(backend, correct);
                Thread probe = new Thread(() -> {
                    while (probing.get() && correct.size() < sampled.size()) {
                        for (Corpus.Entry e : sampled) {
                            if (!correct.containsKey(e.bookId()) && observed.containsKey(e.bookId())
                                    && answersExactly(backend, e, http, memory)) {
                                correct.put(e.bookId(), System.currentTimeMillis());
                            }
                        }
                        sleep(20);
                    }
                }, "probe-" + backend);
                probe.setDaemon(true);
                probe.start();
                probes.add(probe);
            }

            // Workload: submit every task as fast as possible
            HazelcastSubmitter submitter = new HazelcastSubmitter(hz, shards);
            String origin = "benchmark:" + runId;
            long start = System.currentTimeMillis();
            for (Corpus.Entry e : books) {
                IndexTask task = IndexTask.create(e.bookId(), origin);
                taskOf.put(e.bookId(), task.taskId());
                submittedAt.put(e.bookId(), System.currentTimeMillis());
                submitter.submit(task);
            }
            long submittedEnd = System.currentTimeMillis();
            System.out.printf("[BENCHMARK] %s: %d tasks submitted in %d ms%n", runId, books.size(), submittedEnd - start);

            long deadline = start + timeout.toMillis();
            int lastReported = -1;
            while (observed.size() < books.size() && System.currentTimeMillis() < deadline) {
                // Events are the clock; the map is checked too in case an event was missed
                if (observed.size() != lastReported) {
                    lastReported = observed.size();
                    System.out.printf("[BENCHMARK] %d/%d published%n", lastReported, books.size());
                }
                for (Corpus.Entry e : books) {
                    if (!observed.containsKey(e.bookId())) {
                        BookPublication p = published.get(e.bookId());
                        if (p != null && p.taskId().equals(taskOf.get(e.bookId()))) {
                            observed.putIfAbsent(e.bookId(),
                                    new Observed(submittedAt.get(e.bookId()), System.currentTimeMillis(), p));
                        }
                    }
                }
                sleep(observed.size() < books.size() ? 250 : 0);
            }
            boolean complete = observed.size() == books.size();
            long probeDeadline = System.currentTimeMillis() + 60_000;
            while (System.currentTimeMillis() < probeDeadline
                    && firstCorrect.values().stream().anyMatch(m -> m.size() < sampled.size())) {
                sleep(100);
            }
            probing.set(false);
            sampling.set(false);
            published.removeEntryListener(listener);

            write(runId, design, out, books, observed, sampled, firstCorrect, start, hz, indexers, backends,
                    shards, complete, args);
            return complete;
        } finally {
            hz.shutdown();
        }
    }

    // ------------------------------------------------------------------ results

    private static void write(String runId, String design, Path out, List<Corpus.Entry> books,
                              Map<Integer, Observed> observed, List<Corpus.Entry> sampled,
                              Map<String, Map<Integer, Long>> firstCorrect, long start, HazelcastInstance hz,
                              List<String> indexers, List<String> backends, int shards, boolean complete,
                              Args args) throws Exception {
        Map<Integer, Corpus.Entry> byId = new HashMap<>();
        books.forEach(e -> byId.put(e.bookId(), e));

        Path booksCsv = out.resolve("books.csv");
        RecordFile.append(booksCsv, "run_id,book_id,task_id,shard,worker,version,submitted_at,observed_at,"
                + "latency_ms,unique_terms,tokens");
        List<Long> latencies = new ArrayList<>();
        Map<String, Integer> perWorker = new TreeMap<>();
        long lastObserved = start;
        long postings = 0;
        long tokens = 0;
        for (Corpus.Entry e : books) {
            Observed o = observed.get(e.bookId());
            if (o == null) {
                RecordFile.append(booksCsv, String.join(",", runId, Integer.toString(e.bookId()), "", "", "",
                        "", "", "", "", Integer.toString(e.uniqueTerms()), Integer.toString(e.tokens())));
                continue;
            }
            long latency = o.observedAt() - o.submittedAt();
            latencies.add(latency);
            perWorker.merge(o.publication().worker(), 1, Integer::sum);
            lastObserved = Math.max(lastObserved, o.observedAt());
            postings += e.uniqueTerms();
            tokens += e.tokens();
            RecordFile.append(booksCsv, String.join(",", runId, Integer.toString(e.bookId()),
                    o.publication().taskId(), Integer.toString(o.publication().shard()), o.publication().worker(),
                    Long.toString(o.publication().version()), Long.toString(o.submittedAt()),
                    Long.toString(o.observedAt()), Long.toString(latency), Integer.toString(e.uniqueTerms()),
                    Integer.toString(e.tokens())));
        }

        Path freshCsv = out.resolve("freshness.csv");
        RecordFile.append(freshCsv, "run_id,backend,book_id,observed_at,first_correct_at,freshness_ms");
        Map<String, List<Long>> freshness = new TreeMap<>();
        for (String backend : backends) {
            List<Long> values = new ArrayList<>();
            for (Corpus.Entry e : sampled) {
                Observed o = observed.get(e.bookId());
                Long at = firstCorrect.get(backend).get(e.bookId());
                long f = o == null || at == null ? -1 : Math.max(0, at - o.observedAt());
                if (f >= 0) {
                    values.add(f);
                }
                RecordFile.append(freshCsv, String.join(",", runId, quote(backend), Integer.toString(e.bookId()),
                        o == null ? "" : Long.toString(o.observedAt()), at == null ? "" : Long.toString(at),
                        f < 0 ? "" : Long.toString(f)));
            }
            freshness.put(backend, values);
        }

        double seconds = Math.max(1, lastObserved - start) / 1000.0;
        List<Long> allFresh = freshness.values().stream().flatMap(List::stream).toList();
        String summaryHeader = "run_id,design,books,completed,complete,indexers,members,shards,elapsed_s,"
                + "books_per_s,postings_per_s,tokens_per_s,latency_p50_ms,latency_p95_ms,latency_max_ms,"
                + "freshness_samples,freshness_mean_ms,freshness_p95_ms,freshness_max_ms,per_worker";
        String summary = String.join(",", runId, design, Integer.toString(books.size()),
                Integer.toString(observed.size()), Boolean.toString(complete), Integer.toString(indexers.size()),
                Integer.toString(hz.getCluster().getMembers().size()), Integer.toString(shards),
                fmt(seconds), fmt(observed.size() / seconds), fmt(postings / seconds), fmt(tokens / seconds),
                Long.toString(percentile(latencies, 50)), Long.toString(percentile(latencies, 95)),
                Long.toString(percentile(latencies, 100)), Integer.toString(allFresh.size()),
                fmt(allFresh.stream().mapToLong(Long::longValue).average().orElse(-1)),
                Long.toString(percentile(allFresh, 95)), Long.toString(percentile(allFresh, 100)),
                quote(perWorker.toString()));
        RecordFile.append(out.resolve("summary.csv"), summaryHeader);
        RecordFile.append(out.resolve("summary.csv"), summary);
        Path all = out.getParent().resolve("summary.csv");
        if (!Files.exists(all)) {
            RecordFile.append(all, summaryHeader);
        }
        RecordFile.append(all, summary);

        List<String> members = new ArrayList<>();
        for (Member m : hz.getCluster().getMembers()) {
            members.add(MemoryIndex.memberName(m) + "@" + m.getAddress());
        }
        String run = String.join("\n",
                "run_id=" + runId,
                "design=" + design,
                "started_at=" + Instant.ofEpochMilli(start),
                "books=" + books.size() + " (" + books.get(0).bookId() + "-" + books.get(books.size() - 1).bookId() + ")",
                "shards=" + shards,
                "members=" + members,
                "indexers=" + indexers,
                "backends=" + backends,
                "freshness_sample=" + sampled.size() + " books",
                "benchmark_host=" + java.net.InetAddress.getLocalHost().getHostName(),
                "java=" + System.getProperty("java.version"),
                "args=" + args.get("note", ""),
                "");
        Files.writeString(out.resolve("run.txt"), run);
        System.out.println(summaryHeader);
        System.out.println(summary);
        for (Map.Entry<String, List<Long>> f : freshness.entrySet()) {
            System.out.printf("[BENCHMARK] freshness on %s: %d/%d samples, p95 %d ms%n", f.getKey(),
                    f.getValue().size(), sampled.size(), percentile(f.getValue(), 95));
        }
        System.out.println("[BENCHMARK] results in " + out.toAbsolutePath());
    }

    // ------------------------------------------------------------------ probes

    /** Whether the backend answers the marker query of the book with exactly that book. */
    static boolean answersExactly(String backend, Corpus.Entry e, HttpClient http, MemoryIndex memory) {
        try {
            if (backend.equals("memory")) {
                MemoryIndex.SearchResult r = memory.search(e.marker(), null, null, null, 0, 5, Duration.ofSeconds(5));
                return r.total() == 1 && r.results().get(0).bookId() == e.bookId();
            }
            String url = backend.replace("{q}", URLEncoder.encode(e.marker(), StandardCharsets.UTF_8));
            HttpResponse<String> response = http.send(HttpRequest.newBuilder(URI.create(url))
                    .timeout(Duration.ofSeconds(5)).GET().build(), HttpResponse.BodyHandlers.ofString());
            if (response.statusCode() != 200) {
                return false;
            }
            return bookIds(response.body()).equals(List.of(e.bookId()));
        } catch (Exception ex) {
            return false;
        }
    }

    /** {@code results[].book_id} of a Stage 2 search response. */
    static List<Integer> bookIds(String json) {
        JsonObject body = JsonParser.parseString(json).getAsJsonObject();
        JsonArray results = body.getAsJsonArray("results");
        List<Integer> ids = new ArrayList<>();
        if (results != null) {
            for (JsonElement r : results) {
                ids.add(r.getAsJsonObject().get("book_id").getAsInt());
            }
        }
        return ids;
    }

    private static void sampleIndexer(HttpClient http, String url, String runId, Path file) {
        try {
            HttpResponse<String> response = http.send(HttpRequest.newBuilder(URI.create(url + "/index/cluster/status"))
                    .timeout(Duration.ofSeconds(2)).GET().build(), HttpResponse.BodyHandlers.ofString());
            JsonObject s = JsonParser.parseString(response.body()).getAsJsonObject();
            JsonObject r = s.getAsJsonObject("resources");
            int queued = 0;
            for (Map.Entry<String, JsonElement> q : s.getAsJsonObject("queued").entrySet()) {
                queued += q.getValue().getAsInt();
            }
            RecordFile.append(file, String.join(",", runId, url, Long.toString(System.currentTimeMillis()),
                    r.get("process_cpu_load").getAsString(), r.get("process_cpu_cores").getAsString(),
                    r.get("system_cpu_load").getAsString(), r.get("heap_used_mb").getAsString(),
                    r.get("heap_max_mb").getAsString(), r.get("rss_approx_mb").getAsString(),
                    Integer.toString(s.getAsJsonArray("owned_shards").size()), Integer.toString(queued),
                    s.get("in_flight").getAsString()));
        } catch (Exception e) {
            try {
                RecordFile.append(file, String.join(",", runId, url, Long.toString(System.currentTimeMillis()),
                        "", "", "", "", "", "", "", "", "unreachable"));
            } catch (Exception ignored) {
                // nothing else to do
            }
        }
    }

    // ------------------------------------------------------------------ helpers

    /** Submits through the same queues as ingestion. */
    private record HazelcastSubmitter(HazelcastInstance hz, int shards) {
        void submit(IndexTask task) {
            hz.<IndexTask>getQueue(Shards.taskQueue(Shards.shardOf(task.bookId(), shards))).offer(task);
        }
    }

    static long percentile(List<Long> values, int p) {
        if (values.isEmpty()) {
            return -1;
        }
        List<Long> sorted = values.stream().sorted().toList();
        int index = (int) Math.ceil(p / 100.0 * sorted.size()) - 1;
        return sorted.get(Math.max(0, Math.min(sorted.size() - 1, index)));
    }

    private static List<String> split(String value) {
        return Arrays.stream(value.split(",(?=\\s*(http|memory))"))
                .map(String::trim).filter(s -> !s.isEmpty()).toList();
    }

    private static String fmt(double v) {
        return String.format(Locale.ROOT, "%.2f", v);
    }

    private static String quote(String s) {
        return "\"" + s.replace("\"", "'") + "\"";
    }

    private static void sleep(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
