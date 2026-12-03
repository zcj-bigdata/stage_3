package com.zcj.indexing.tools;

import com.zcj.common.Datalake;
import com.zcj.indexing.cluster.ClusterIndexingApp;
import com.zcj.indexing.cluster.ClusterSettings;
import com.zcj.indexing.cluster.DocumentSource;
import com.zcj.indexing.cluster.HazelcastSetup;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The benchmark and the integrity check, end to end, against two indexers of each design:
 * every book published, results and summary written, every book OK in the integrity report.
 * Tagged "cluster".
 */
@Tag("cluster")
class ToolsClusterTest {

    private static int freePort() throws Exception {
        try (ServerSocket socket = new ServerSocket(0)) {
            return socket.getLocalPort();
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"A", "B"})
    void benchmarkAndIntegrityCheckRunAgainstTwoIndexers(String design) throws Exception {
        Path base = Files.createTempDirectory("tools-" + design);
        Datalake datalake = new Datalake(base.resolve("datalake"));
        Path corpus = base.resolve("corpus.csv");
        Corpus.prepare(Path.of("..", "sample_data"), datalake, 200_000, 20, corpus);

        String cluster = "it-tools-" + UUID.randomUUID();
        ClusterSettings template = new ClusterSettings("template", 0, "", cluster, List.of("127.0.0.1"), 5701, "",
                4, base, base, Duration.ofSeconds(3), Duration.ofSeconds(10), 5, 20, base.resolve("datalake"), design);
        ClusterSettings a = template.withWorker("worker-a", freePort(), base.resolve("a"));
        ClusterSettings b = template.withWorker("worker-b", freePort(), base.resolve("b"));
        DocumentSource docs = DocumentSource.datalake(datalake);
        try (ClusterIndexingApp.Running nodeA = ClusterIndexingApp.start(a, HazelcastSetup.start(a), docs);
             ClusterIndexingApp.Running nodeB = ClusterIndexingApp.start(b, HazelcastSetup.start(b), docs)) {
            long end = System.currentTimeMillis() + 30_000;
            while (nodeA.ownership().ownedShards().size() + nodeB.ownership().ownedShards().size() < 4
                    && System.currentTimeMillis() < end) {
                Thread.sleep(200);
            }
            Path results = base.resolve("results");
            String runId = design + "-test";
            boolean complete = IndexBenchmark.run(new String[]{
                    "--run-id", runId, "--design", design, "--corpus", corpus.toString(),
                    "--cluster", cluster, "--members", "127.0.0.1",
                    "--indexers", a.advertisedUrl() + "," + b.advertisedUrl(),
                    "--backends", design.equals("B") ? "memory" : "",
                    "--freshness-sample", "5", "--timeout", "120", "--out", results.toString()});
            assertTrue(complete, "every book published");
            List<String> summary = Files.readAllLines(results.resolve(runId).resolve("summary.csv"));
            assertEquals(2, summary.size());
            assertTrue(summary.get(1).startsWith(runId + "," + design + ",20,20,true"), summary.get(1));
            assertEquals(21, Files.readAllLines(results.resolve(runId).resolve("books.csv")).size());
            assertTrue(Files.readAllLines(results.resolve(runId).resolve("resources.csv")).size() > 1);

            int exit = IntegrityCheck.run(new String[]{
                    "--design", design, "--corpus", corpus.toString(),
                    "--expected", results.resolve(runId).resolve("books.csv").toString(),
                    "--cluster", cluster, "--members", "127.0.0.1",
                    "--out", results.resolve(runId).resolve("integrity.csv").toString()});
            assertEquals(0, exit);
            List<String> rows = Files.readAllLines(results.resolve(runId).resolve("integrity.csv"));
            assertEquals(21, rows.size());
            assertTrue(rows.stream().skip(1).allMatch(r -> r.contains(",OK,")), String.join("\n", rows));
        }
    }
}
