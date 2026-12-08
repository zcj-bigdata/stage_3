package com.zcj.search.tools;

import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;

import java.io.BufferedWriter;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.TreeMap;

/**
 * Records how the routing pool of the search API changes, to trace a new instance joining,
 * an unavailable instance leaving and a recovered instance serving again, and to measure
 * how long each change takes to propagate.
 *
 * Every {@code --interval-ms} it reads, on the same clock:
 * <ul>
 *   <li>the health of every registered instance in Consul ({@code /v1/health/service/<name>}):
 *       passing, warning or critical, and which instances are registered at all;</li>
 *   <li>the effective routing membership of the gateway ({@code :8081/routing}, rendered by
 *       consul-template into the Nginx upstream).</li>
 * </ul>
 * Each change is one row of {@code <out>/<run-id>-routing.csv}:
 * {@code at, source, instance, from, to, propagation_ms}. For a gateway change,
 * {@code propagation_ms} is the time since the Consul change of the same instance that
 * caused it (check result → routed or no longer routed).
 *
 * <pre>
 *   deploy/search-tool.sh RoutingWatch --run-id A-fault-1n-r1 --consul http://10.0.0.10:8500 \
 *       --gateway-ops http://10.0.0.10:8081 --out docs/benchmarks/stage3/routing [--interval-ms 200]
 * </pre>
 * Stops with Ctrl+C (the file is written as it goes).
 */
public final class RoutingWatch {

    private RoutingWatch() {
    }

    public static void main(String[] argv) throws Exception {
        Map<String, String> args = GatewayLoad.parse(argv);
        String runId = GatewayLoad.required(args, "run-id");
        String consul = GatewayLoad.required(args, "consul").replaceAll("/+$", "");
        String ops = GatewayLoad.required(args, "gateway-ops").replaceAll("/+$", "");
        String service = args.getOrDefault("service", "zcj-search");
        long interval = Long.parseLong(args.getOrDefault("interval-ms", "200"));
        Path out = Path.of(args.getOrDefault("out", "data/routing"));
        Files.createDirectories(out);
        Path file = out.resolve(runId + "-routing.csv");
        if (!Files.exists(file)) {
            Files.writeString(file, "run_id,at,source,instance,from,to,propagation_ms\n");
        }

        HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).build();
        Map<String, String> consulState = new HashMap<>();
        Map<String, String> routed = new HashMap<>();
        Map<String, Long> consulChangedAt = new HashMap<>();
        System.out.printf("[ROUTING] watching %s (Consul %s, gateway %s) every %d ms -> %s%n",
                service, consul, ops, interval, file);

        try (BufferedWriter w = Files.newBufferedWriter(file, StandardOpenOption.APPEND)) {
            while (true) {
                long now = System.currentTimeMillis();
                // Consul: aggregated status of every registered instance
                Map<String, String> health = new TreeMap<>();
                try {
                    String body = get(http, consul + "/v1/health/service/" + service);
                    for (JsonElement e : JsonParser.parseString(body).getAsJsonArray()) {
                        JsonObject entry = e.getAsJsonObject();
                        String id = entry.getAsJsonObject("Service").get("ID").getAsString();
                        String status = "passing";
                        for (JsonElement c : entry.getAsJsonArray("Checks")) {
                            String s = c.getAsJsonObject().get("Status").getAsString();
                            if (s.equals("critical") || (s.equals("warning") && status.equals("passing"))) {
                                status = s;
                            }
                        }
                        health.put(id, status);
                    }
                } catch (Exception e) {
                    health = null;  // Consul unreachable this time: no change recorded
                }
                if (health != null) {
                    for (String id : union(consulState, health)) {
                        String before = consulState.getOrDefault(id, "absent");
                        String after = health.getOrDefault(id, "absent");
                        if (!before.equals(after)) {
                            consulChangedAt.put(id, now);
                            row(w, runId, now, "consul", id, before, after, "");
                        }
                    }
                    consulState = new HashMap<>(health);
                }

                // Gateway: instances rendered into the Nginx upstream
                Map<String, String> pool = new TreeMap<>();
                try {
                    JsonObject routing = JsonParser.parseString(get(http, ops + "/routing")).getAsJsonObject();
                    for (JsonElement e : routing.getAsJsonArray("routed")) {
                        pool.put(e.getAsJsonObject().get("id").getAsString(), "routed");
                    }
                } catch (Exception e) {
                    pool = null;
                }
                if (pool != null) {
                    for (String id : union(routed, pool)) {
                        String before = routed.getOrDefault(id, "not_routed");
                        String after = pool.getOrDefault(id, "not_routed");
                        if (!before.equals(after)) {
                            Long cause = consulChangedAt.get(id);
                            row(w, runId, now, "gateway", id, before, after, cause == null ? "" : Long.toString(now - cause));
                        }
                    }
                    routed = new HashMap<>(pool);
                }
                w.flush();
                Thread.sleep(interval);
            }
        }
    }

    private static java.util.Set<String> union(Map<String, String> a, Map<String, String> b) {
        java.util.Set<String> ids = new java.util.TreeSet<>(a.keySet());
        ids.addAll(b.keySet());
        return ids;
    }

    private static void row(BufferedWriter w, String runId, long at, String source, String id, String from,
                            String to, String propagation) throws java.io.IOException {
        String line = String.join(",", runId, Instant.ofEpochMilli(at).toString(), source, id, from, to, propagation);
        w.write(line);
        w.newLine();
        System.out.println("[ROUTING] " + line);
    }

    private static String get(HttpClient http, String url) throws Exception {
        HttpResponse<String> r = http.send(HttpRequest.newBuilder(URI.create(url)).timeout(Duration.ofSeconds(2)).build(),
                HttpResponse.BodyHandlers.ofString());
        if (r.statusCode() != 200) {
            throw new IllegalStateException(url + " answered " + r.statusCode());
        }
        return r.body();
    }
}
