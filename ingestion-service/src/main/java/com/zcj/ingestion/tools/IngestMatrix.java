package com.zcj.ingestion.tools;

import com.zcj.common.RecordFile;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * Ingestion column of the node-by-task matrix: fetches {@code GET /ingest/evidence} of every
 * ingestion worker and writes one row per executed ingestion task with the node that ran it.
 *
 * <pre>
 *   deploy/ingest-tool.sh IngestMatrix --workers http://10.0.0.11:7001,http://10.0.0.12:7001 \
 *        [--run ING-2n-r1] --out docs/benchmarks/stage3/ING-2n-r1/node-task-matrix-ingestion.csv
 * </pre>
 * {@code --run} keeps only the tasks of that benchmark run (origin {@code benchmark:<run>}).
 */
public final class IngestMatrix {

    public static void main(String[] argv) throws Exception {
        Args args = new Args(argv);
        List<String> workers = ClusterClient.split(args.required("workers"));
        String run = args.get("run", "");
        Path out = Path.of(args.get("out", "node-task-matrix-ingestion.csv"));
        if (out.toAbsolutePath().getParent() != null) {
            Files.createDirectories(out.toAbsolutePath().getParent());
        }
        Files.deleteIfExists(out);
        RecordFile.append(out, "task_type,node_url,worker,task_id,book_id,attempt,origin,status,confirmed_at_utc,"
                + "holders,index_task_id");
        HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(3)).build();
        Map<String, String> example = new TreeMap<>();
        Map<String, Integer> perNode = new TreeMap<>();
        for (String url : workers) {
            String csv;
            try {
                csv = http.send(HttpRequest.newBuilder(URI.create(url + "/ingest/evidence")).timeout(Duration.ofSeconds(10))
                        .GET().build(), HttpResponse.BodyHandlers.ofString()).body();
            } catch (Exception e) {
                System.out.printf("[MATRIX] %s unreachable: %s%n", url, e.getMessage());
                continue;
            }
            for (String line : csv.split("\n")) {
                String[] f = line.split(",", -1);
                if (f.length < 15 || f[0].equals("task_id")) {
                    continue;
                }
                // task_id,book_id,attempt,worker,origin,status,enqueued_at,taken_at,stored_at,confirmed_at,
                // replicas,holders,body_sha256,index_task_id,detail
                if (!run.isEmpty() && !f[4].equals("benchmark:" + run)) {
                    continue;
                }
                String confirmed = f[9].isEmpty() || f[9].equals("0") ? ""
                        : Instant.ofEpochMilli(Long.parseLong(f[9])).toString();
                RecordFile.append(out, String.join(",", "ingest", url, f[3], f[0], f[1], f[2], f[4], f[5],
                        confirmed, f[11], f[13]));
                if (f[5].equals("downloaded")) {
                    perNode.merge(f[3] + " (" + url + ")", 1, Integer::sum);
                    example.putIfAbsent(f[3] + " (" + url + ")", "task " + f[0] + ", book " + f[1]);
                }
            }
        }
        System.out.println("[MATRIX] ingestion tasks executed (downloaded) per node:");
        perNode.forEach((node, n) -> System.out.printf("  %-50s %5d   e.g. %s%n", node, n, example.get(node)));
        System.out.printf("[MATRIX] written %s%n", out.toAbsolutePath());
    }
}
