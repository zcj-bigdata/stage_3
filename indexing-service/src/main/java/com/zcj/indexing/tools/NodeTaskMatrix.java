package com.zcj.indexing.tools;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.zcj.common.RecordFile;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * Indexing column of the node-by-task matrix: fetches the evidence of every indexer
 * ({@code GET /index/evidence}) and its identity ({@code GET /index/cluster/status}), and writes
 * one row per executed indexing task with the node that performed it.
 *
 * <pre>
 *   deploy/tool.sh NodeTaskMatrix --indexers http://10.0.0.11:7002,http://10.0.0.12:7002 \
 *        --out docs/benchmarks/stage3/node-task-matrix-indexing.csv [--run A-2n-r1]
 * </pre>
 *
 * {@code --run} keeps only the tasks submitted by that benchmark run (origin
 * {@code benchmark:<run>}); without it every task is listed. The summary printed at the end
 * (tasks per node) is the "indexing" cell of each node in the matrix, with one task id as
 * evidence.
 */
public final class NodeTaskMatrix {

    public static void main(String[] argv) throws Exception {
        Args args = new Args(argv);
        List<String> indexers = Arrays.stream(args.required("indexers").split(","))
                .map(String::trim).filter(s -> !s.isEmpty()).toList();
        String run = args.get("run", "");
        Path out = Path.of(args.get("out", "node-task-matrix-indexing.csv"));
        if (out.toAbsolutePath().getParent() != null) {
            Files.createDirectories(out.toAbsolutePath().getParent());
        }
        Files.deleteIfExists(out);
        RecordFile.append(out, "task_type,node_url,worker,hazelcast_member,design,task_id,book_id,shard,attempt,"
                + "origin,published_at_utc,version,epoch");

        HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(3)).build();
        Map<String, List<String>> perNode = new TreeMap<>();
        for (String url : indexers) {
            String member = "unreachable";
            try {
                JsonObject status = JsonParser.parseString(get(http, url + "/index/cluster/status"))
                        .getAsJsonObject();
                member = status.get("hazelcast_member").getAsString();
            } catch (Exception e) {
                System.out.printf("[MATRIX] %s status unavailable: %s%n", url, e);
            }
            String csv;
            try {
                csv = get(http, url + "/index/evidence");
            } catch (Exception e) {
                System.out.printf("[MATRIX] %s evidence unavailable: %s%n", url, e);
                continue;
            }
            for (String line : csv.split("\n")) {
                if (line.isBlank() || line.startsWith("task_id")) {
                    continue;
                }
                // task_id,book_id,shard,attempt,worker,origin,enqueued_at,taken_at,committed_at,
                // published_at,version,epoch,design
                String[] f = line.split(",", -1);
                if (f.length < 12 || (!run.isEmpty() && !f[5].equals("benchmark:" + run))) {
                    continue;
                }
                String design = f.length > 12 ? f[12] : "A";
                String published = Instant.ofEpochMilli(Long.parseLong(f[9])).toString();
                RecordFile.append(out, String.join(",", "indexing", url, f[4], member, design, f[0], f[1],
                        f[2], f[3], f[5], published, f[10], f[11]));
                perNode.computeIfAbsent(f[4] + " @ " + member, k -> new ArrayList<>()).add(f[0] + " (book " + f[1] + ")");
            }
        }
        System.out.println("[MATRIX] indexing tasks per node" + (run.isEmpty() ? "" : " for run " + run) + ":");
        for (Map.Entry<String, List<String>> e : perNode.entrySet()) {
            System.out.printf("  %-45s %5d tasks, e.g. %s%n", e.getKey(), e.getValue().size(), e.getValue().get(0));
        }
        System.out.println("[MATRIX] rows in " + out.toAbsolutePath());
    }

    private static String get(HttpClient http, String url) throws Exception {
        HttpResponse<String> r = http.send(HttpRequest.newBuilder(URI.create(url)).timeout(Duration.ofSeconds(10))
                .GET().build(), HttpResponse.BodyHandlers.ofString());
        if (r.statusCode() != 200) {
            throw new IllegalStateException("HTTP " + r.statusCode());
        }
        return r.body();
    }
}
