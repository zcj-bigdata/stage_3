package com.zcj.search.tools;

import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;

import java.io.BufferedWriter;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.security.MessageDigest;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Search workload through the gateway, for the comparative benchmark and the fault tests.
 *
 * <b>Open loop</b>: requests are sent at a fixed rate ({@code --rate} per second) whatever
 * the answers, as real users would do. A slow or failing backend therefore shows up as
 * latency, errors or timeouts instead of silently lowering the offered load, and the
 * requests keep coming before, during and after a fault.
 *
 * For every request it records the gateway request id, the replica that served it
 * ({@code X-Served-By}), the index state it used ({@code X-Index-State}), the status, the
 * latency and a fingerprint of the answer (total + book ids + hits). The fingerprint checks
 * query equivalence: while the index does not change, every replica must give the same
 * answer to the same query, and a run can be compared with the expected answers of a
 * baseline run ({@code --expected}).
 *
 * <pre>
 *   deploy/search-tool.sh GatewayLoad --run-id A-3n-r1 --design A \
 *       --gateway http://10.0.0.10:8080 --rate 40 --duration 120 --warmup 10 \
 *       --out docs/benchmarks/stage3/search [--expected docs/benchmarks/stage3/search/expected.csv]
 *       [--write-expected docs/benchmarks/stage3/search/expected.csv] [--timeout 5]
 *       [--prefix none]   (to load one replica directly instead of the gateway's /api)
 * </pre>
 *
 * Output in {@code <out>/<run-id>/}: {@code requests.csv} (one row per request),
 * {@code timeline.csv} (one row per second: sent, successful, failed, p95, replicas that
 * answered), {@code summary.csv} (also appended to {@code <out>/summary.csv}).
 */
public final class GatewayLoad {

    /** Fixed query mix: rare and frequent words, AND, filters, pagination, no match, heavy query. */
    static final List<String> QUERIES = List.of(
            "q=darcy",
            "q=the",
            "q=monster%20creature",
            "q=sherlock%20holmes",
            "q=love&author=austen",
            "q=the&language=en&limit=20",
            "q=the&offset=40&limit=20",
            "q=the&year=1998",
            "q=zzzzqx",
            "q=it%20was%20the%20best%20of%20times");

    record Sample(long seq, long sentAtMs, String query, int status, double millis, String requestId,
                  String servedBy, String indexState, String fingerprint, String error, boolean warmup) {
    }

    private GatewayLoad() {
    }

    public static void main(String[] argv) throws Exception {
        Map<String, String> args = parse(argv);
        String runId = required(args, "run-id");
        String design = args.getOrDefault("design", "?");
        String gateway = required(args, "gateway").replaceAll("/+$", "");
        double rate = Double.parseDouble(args.getOrDefault("rate", "20"));
        int duration = Integer.parseInt(args.getOrDefault("duration", "60"));
        int warmup = Integer.parseInt(args.getOrDefault("warmup", "5"));
        Duration timeout = Duration.ofSeconds(Long.parseLong(args.getOrDefault("timeout", "5")));
        // "/api" through the gateway; "" to load one replica directly (local rehearsal)
        String prefix = args.getOrDefault("prefix", "/api").replace("none", "");
        Path out = Path.of(args.getOrDefault("out", "data/search-load")).resolve(runId);
        Map<String, String> expected = args.containsKey("expected")
                ? readExpected(Path.of(args.get("expected"))) : Map.of();

        Files.createDirectories(out);
        System.out.printf("[LOAD] %s: %s at %.1f req/s for %d s (+%d s warm-up), timeout %s%n",
                runId, gateway, rate, duration, warmup, timeout);
        List<Sample> samples = run(gateway + prefix, rate, warmup, duration, timeout);

        writeRequests(out.resolve("requests.csv"), runId, samples);
        writeTimeline(out.resolve("timeline.csv"), runId, samples);
        String summary = summary(runId, design, gateway, rate, duration, samples, expected);
        String header = "run_id,design,gateway,rate,duration_s,sent,ok,http_errors,timeouts,conn_errors,"
                + "ok_per_s,mean_ms,p50_ms,p95_ms,p99_ms,max_ms,longest_gap_ms,replicas,inconsistent_queries,"
                + "unexpected_answers,per_replica";
        Files.writeString(out.resolve("summary.csv"), header + "\n" + summary + "\n");
        Path all = out.getParent().resolve("summary.csv");
        if (!Files.exists(all)) {
            Files.writeString(all, header + "\n");
        }
        Files.writeString(all, summary + "\n", StandardOpenOption.APPEND);
        if (args.containsKey("write-expected")) {
            writeExpected(Path.of(args.get("write-expected")), samples);
        }
        System.out.println(header);
        System.out.println(summary);
    }

    static List<Sample> run(String base, double rate, int warmup, int duration, Duration timeout)
            throws InterruptedException {
        ExecutorService pool = Executors.newFixedThreadPool(32);
        HttpClient http = HttpClient.newBuilder()
                .connectTimeout(Duration.ofSeconds(2))
                .version(HttpClient.Version.HTTP_1_1)
                .executor(pool)
                .build();
        ConcurrentLinkedQueue<Sample> samples = new ConcurrentLinkedQueue<>();
        List<CompletableFuture<Void>> pending = new ArrayList<>();
        long intervalNanos = (long) (1_000_000_000L / rate);
        long total = (long) Math.ceil(rate * (warmup + duration));
        long warmupCount = (long) Math.ceil(rate * warmup);
        long start = System.nanoTime();
        AtomicLong seq = new AtomicLong();

        for (long i = 0; i < total; i++) {
            long due = start + i * intervalNanos;
            long wait = due - System.nanoTime();
            if (wait > 0) {
                TimeUnit.NANOSECONDS.sleep(wait);
            }
            long n = seq.getAndIncrement();
            String query = QUERIES.get((int) (n % QUERIES.size()));
            boolean isWarmup = n < warmupCount;
            long sentAt = System.currentTimeMillis();
            long t0 = System.nanoTime();
            HttpRequest request = HttpRequest.newBuilder(URI.create(base + "/search?" + query))
                    .timeout(timeout).GET().build();
            pending.add(http.sendAsync(request, HttpResponse.BodyHandlers.ofString())
                    .handle((response, error) -> {
                        double ms = (System.nanoTime() - t0) / 1e6;
                        if (error != null) {
                            Throwable cause = error.getCause() != null ? error.getCause() : error;
                            String kind = cause instanceof java.net.http.HttpTimeoutException ? "timeout" : "connection";
                            samples.add(new Sample(n, sentAt, query, 0, ms, "", "", "", "",
                                    kind + ": " + cause.getClass().getSimpleName(), isWarmup));
                        } else {
                            samples.add(new Sample(n, sentAt, query, response.statusCode(), ms,
                                    response.headers().firstValue("X-Request-Id").orElse(""),
                                    response.headers().firstValue("X-Served-By").orElse(""),
                                    response.headers().firstValue("X-Index-State").orElse(""),
                                    response.statusCode() == 200 ? fingerprint(response.body()) : "",
                                    "", isWarmup));
                        }
                        return null;
                    }));
        }
        CompletableFuture.allOf(pending.toArray(new CompletableFuture[0])).join();
        pool.shutdown();
        List<Sample> list = new ArrayList<>(samples);
        list.sort((a, b) -> Long.compare(a.seq(), b.seq()));
        return list;
    }

    /** sha256 of total + (book_id, hits) of every result: equal answers have equal fingerprints. */
    static String fingerprint(String body) {
        try {
            JsonObject json = JsonParser.parseString(body).getAsJsonObject();
            StringBuilder sb = new StringBuilder().append(json.get("total").getAsLong());
            for (JsonElement e : json.getAsJsonArray("results")) {
                JsonObject r = e.getAsJsonObject();
                sb.append('|').append(r.get("book_id").getAsInt()).append(':').append(r.get("hits").getAsLong());
            }
            byte[] digest = MessageDigest.getInstance("SHA-256").digest(sb.toString().getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(digest, 0, 8);
        } catch (Exception e) {
            return "unparseable";
        }
    }

    // ------------------------------------------------------------------ output

    private static void writeRequests(Path file, String runId, List<Sample> samples) throws IOException {
        try (BufferedWriter w = Files.newBufferedWriter(file)) {
            w.write("run_id,seq,sent_at,query,status,millis,request_id,served_by,index_state,fingerprint,error,warmup\n");
            for (Sample s : samples) {
                w.write(String.join(",", runId, Long.toString(s.seq()), Instant.ofEpochMilli(s.sentAtMs()).toString(),
                        csv(s.query()), Integer.toString(s.status()), fmt(s.millis()), s.requestId(),
                        csv(s.servedBy()), csv(s.indexState()), s.fingerprint(), csv(s.error()),
                        Boolean.toString(s.warmup())));
                w.write('\n');
            }
        }
    }

    /** One row per second of the run: what an observer of the fault timeline needs. */
    private static void writeTimeline(Path file, String runId, List<Sample> samples) throws IOException {
        if (samples.isEmpty()) {
            return;
        }
        long t0 = samples.get(0).sentAtMs();
        Map<Long, List<Sample>> bySecond = new TreeMap<>();
        for (Sample s : samples) {
            bySecond.computeIfAbsent((s.sentAtMs() - t0) / 1000, k -> new ArrayList<>()).add(s);
        }
        try (BufferedWriter w = Files.newBufferedWriter(file)) {
            w.write("run_id,second,at,sent,ok,failed,p95_ms,max_ms,replicas\n");
            for (Map.Entry<Long, List<Sample>> e : bySecond.entrySet()) {
                List<Sample> list = e.getValue();
                List<Double> ok = list.stream().filter(s -> s.status() == 200).map(Sample::millis).sorted().toList();
                Map<String, Integer> replicas = new TreeMap<>();
                list.stream().filter(s -> s.status() == 200).forEach(s -> replicas.merge(s.servedBy(), 1, Integer::sum));
                w.write(String.join(",", runId, Long.toString(e.getKey()),
                        Instant.ofEpochMilli(t0 + e.getKey() * 1000).toString(), Integer.toString(list.size()),
                        Integer.toString(ok.size()), Integer.toString(list.size() - ok.size()),
                        fmt(percentile(ok, 95)), fmt(percentile(ok, 100)), csv(replicas.toString())));
                w.write('\n');
            }
        }
    }

    static String summary(String runId, String design, String gateway, double rate, int duration,
                          List<Sample> all, Map<String, String> expected) {
        List<Sample> measured = all.stream().filter(s -> !s.warmup()).toList();
        List<Double> ok = measured.stream().filter(s -> s.status() == 200).map(Sample::millis).sorted().toList();
        long httpErrors = measured.stream().filter(s -> s.status() >= 400).count();
        long timeouts = measured.stream().filter(s -> s.error().startsWith("timeout")).count();
        long connErrors = measured.stream().filter(s -> s.error().startsWith("connection")).count();
        Map<String, Integer> perReplica = new TreeMap<>();
        measured.stream().filter(s -> s.status() == 200).forEach(s -> perReplica.merge(s.servedBy(), 1, Integer::sum));

        // Longest time without any successful answer (outage seen by the users)
        long longestGap = 0;
        long lastOk = measured.isEmpty() ? 0 : measured.get(0).sentAtMs();
        for (Sample s : measured) {
            if (s.status() == 200) {
                longestGap = Math.max(longestGap, s.sentAtMs() - lastOk);
                lastOk = s.sentAtMs();
            }
        }
        if (!measured.isEmpty()) {
            longestGap = Math.max(longestGap, measured.get(measured.size() - 1).sentAtMs() - lastOk);
        }

        // Equivalence: one answer per query across replicas, and the expected one if given
        Map<String, java.util.Set<String>> answers = new LinkedHashMap<>();
        measured.stream().filter(s -> s.status() == 200)
                .forEach(s -> answers.computeIfAbsent(s.query(), q -> new java.util.TreeSet<>()).add(s.fingerprint()));
        long inconsistent = answers.values().stream().filter(set -> set.size() > 1).count();
        long unexpected = expected.isEmpty() ? -1 : measured.stream()
                .filter(s -> s.status() == 200 && expected.containsKey(s.query())
                        && !expected.get(s.query()).equals(s.fingerprint()))
                .count();

        double mean = ok.stream().mapToDouble(Double::doubleValue).average().orElse(0);
        return String.join(",", runId, design, gateway, fmt(rate), Integer.toString(duration),
                Integer.toString(measured.size()), Integer.toString(ok.size()), Long.toString(httpErrors),
                Long.toString(timeouts), Long.toString(connErrors), fmt(ok.size() / (double) duration), fmt(mean),
                fmt(percentile(ok, 50)), fmt(percentile(ok, 95)), fmt(percentile(ok, 99)), fmt(percentile(ok, 100)),
                Long.toString(longestGap), Integer.toString(perReplica.size()), Long.toString(inconsistent),
                Long.toString(unexpected), csv(perReplica.toString()));
    }

    private static void writeExpected(Path file, List<Sample> samples) throws IOException {
        Map<String, java.util.Set<String>> answers = new TreeMap<>();
        samples.stream().filter(s -> s.status() == 200)
                .forEach(s -> answers.computeIfAbsent(s.query(), q -> new java.util.TreeSet<>()).add(s.fingerprint()));
        Files.createDirectories(file.toAbsolutePath().getParent());
        try (BufferedWriter w = Files.newBufferedWriter(file)) {
            w.write("query,fingerprint\n");
            for (Map.Entry<String, java.util.Set<String>> e : answers.entrySet()) {
                if (e.getValue().size() != 1) {
                    throw new IllegalStateException("query " + e.getKey() + " had different answers "
                            + e.getValue() + ": the index changed during the run, expected answers not written");
                }
                w.write(csv(e.getKey()) + "," + e.getValue().iterator().next() + "\n");
            }
        }
        System.out.println("[LOAD] expected answers written to " + file);
    }

    private static Map<String, String> readExpected(Path file) throws IOException {
        Map<String, String> expected = new LinkedHashMap<>();
        List<String> lines = Files.readAllLines(file);
        for (String line : lines.subList(1, lines.size())) {
            int comma = line.lastIndexOf(',');
            String query = line.substring(0, comma);
            if (query.startsWith("\"")) {
                query = query.substring(1, query.length() - 1).replace("\"\"", "\"");
            }
            expected.put(query, line.substring(comma + 1));
        }
        return expected;
    }

    // ------------------------------------------------------------------ helpers

    static double percentile(List<Double> sorted, int p) {
        if (sorted.isEmpty()) {
            return 0;
        }
        int index = (int) Math.ceil(p / 100.0 * sorted.size()) - 1;
        return sorted.get(Math.max(0, Math.min(sorted.size() - 1, index)));
    }

    static Map<String, String> parse(String[] argv) {
        Map<String, String> args = new LinkedHashMap<>();
        for (int i = 0; i < argv.length; i++) {
            if (!argv[i].startsWith("--")) {
                throw new IllegalArgumentException("unexpected argument " + argv[i]);
            }
            String key = argv[i].substring(2);
            String value = i + 1 < argv.length && !argv[i + 1].startsWith("--") ? argv[++i] : "true";
            args.put(key, value);
        }
        return args;
    }

    static String required(Map<String, String> args, String key) {
        String value = args.get(key);
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("--" + key + " is required");
        }
        return value;
    }

    static String fmt(double value) {
        return String.format(Locale.ROOT, "%.2f", value);
    }

    static String csv(String value) {
        if (value == null) {
            return "";
        }
        return value.contains(",") || value.contains("\"") ? "\"" + value.replace("\"", "\"\"") + "\"" : value;
    }
}
