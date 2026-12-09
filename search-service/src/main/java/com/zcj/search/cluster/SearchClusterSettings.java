package com.zcj.search.cluster;

import com.zcj.common.Config;

import java.net.InetAddress;
import java.net.URI;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;

/**
 * Configuration of a search replica in cluster mode ({@code SEARCH_DESIGN=A} or {@code B}).
 * Every value comes from an environment variable, so any worker becomes a search replica,
 * or changes host, without source changes.
 *
 * <pre>
 *   SEARCH_DESIGN                A = versioned shard copies, B = in-memory index
 *   WORKER_ID                    id of this worker, used as evidence      (default: hostname-pid)
 *   PORT                         HTTP port                                (default: 7003)
 *   ADVERTISED_URL               URL other nodes use to reach this one    (default: http://hostname:PORT)
 *   SEARCH_THREADS               request threads of the HTTP server       (default: 200)
 *   HZ_CLUSTER_NAME              Hazelcast cluster name                   (default: zcj-search)
 *   HZ_MEMBERS                   host[:port] of the members, comma-separated (default: 127.0.0.1)
 *   HZ_PORT                      first Hazelcast port of this member      (default: 5701, auto-increment)
 *   HZ_PUBLIC_ADDRESS            address announced to the other members   (default: auto)
 *   INDEX_SHARDS                 number of index shards (same as indexers) (default: 4)
 *   SEARCH_DATA_DIR              local copies of the shards (design A)    (default: data/search)
 *   EVIDENCE_DIR                 CSV evidence of requests and events      (default: data/evidence)
 *   SEARCH_MAX_STALENESS_SECONDS how long a replica may stay behind a published version
 *                                before it stops being ready              (default: 30)
 *   MANIFEST_POLL_SECONDS        fallback poll of the manifest (design A) (default: 2)
 *   SNAPSHOT_TIMEOUT_SECONDS     deadline of one snapshot download        (default: 60)
 *   SEARCH_QUERY_TIMEOUT_SECONDS deadline of the remote lookups (design B) (default: 10)
 *   CONSUL_URL                   Consul agent to register with, e.g. http://10.0.0.10:8500
 *                                (blank: no registration)
 *   CONSUL_SERVICE               service name in Consul                   (default: zcj-search)
 *   CONSUL_CHECK_INTERVAL        interval of the readiness check          (default: 1s)
 * </pre>
 */
public record SearchClusterSettings(
        String design,
        String workerId,
        int port,
        String advertisedUrl,
        int maxThreads,
        String clusterName,
        List<String> members,
        int hazelcastPort,
        String publicAddress,
        int shardCount,
        Path dataDir,
        Path evidenceDir,
        Duration maxStaleness,
        Duration manifestPoll,
        Duration snapshotTimeout,
        Duration queryTimeout,
        String consulUrl,
        String consulService,
        String consulCheckInterval
) {

    public static SearchClusterSettings fromEnvironment() {
        String host = hostname();
        int port = Config.port(Config.SEARCH_PORT);
        int shards = Config.getInt("INDEX_SHARDS", 4);
        if (shards <= 0) {
            throw new IllegalArgumentException("INDEX_SHARDS must be positive");
        }
        return new SearchClusterSettings(
                design(Config.get("SEARCH_DESIGN", "A")),
                Config.get("WORKER_ID", host + "-" + ProcessHandle.current().pid()),
                port,
                Config.get("ADVERTISED_URL", "http://" + host + ":" + port),
                Config.getInt("SEARCH_THREADS", 200),
                Config.get("HZ_CLUSTER_NAME", "zcj-search"),
                parseMembers(Config.get("HZ_MEMBERS", "127.0.0.1")),
                Config.getInt("HZ_PORT", 5701),
                Config.get("HZ_PUBLIC_ADDRESS", ""),
                shards,
                Path.of(Config.get("SEARCH_DATA_DIR", "data/search")),
                Path.of(Config.get("EVIDENCE_DIR", "data/evidence")),
                Duration.ofSeconds(Config.getInt("SEARCH_MAX_STALENESS_SECONDS", 30)),
                Duration.ofSeconds(Config.getInt("MANIFEST_POLL_SECONDS", 2)),
                Duration.ofSeconds(Config.getInt("SNAPSHOT_TIMEOUT_SECONDS", 60)),
                Duration.ofSeconds(Config.getInt("SEARCH_QUERY_TIMEOUT_SECONDS", 10)),
                Config.get("CONSUL_URL", ""),
                Config.get("CONSUL_SERVICE", "zcj-search"),
                Config.get("CONSUL_CHECK_INTERVAL", "1s"));
    }

    /** Host part of the advertised URL: the address the gateway routes to. */
    public String advertisedHost() {
        return URI.create(advertisedUrl).getHost();
    }

    /** Port part of the advertised URL. */
    public int advertisedPort() {
        int p = URI.create(advertisedUrl).getPort();
        return p > 0 ? p : port;
    }

    /** Copy for another worker in the same JVM (tests). */
    public SearchClusterSettings withWorker(String id, int newPort, Path base) {
        return new SearchClusterSettings(design, id, newPort, "http://127.0.0.1:" + newPort, maxThreads,
                clusterName, members, hazelcastPort, publicAddress, shardCount, base.resolve("search"),
                base.resolve("evidence"), maxStaleness, manifestPoll, snapshotTimeout, queryTimeout,
                consulUrl, consulService, consulCheckInterval);
    }

    static List<String> parseMembers(String value) {
        return Arrays.stream(value.split("[,\\s]+"))
                .map(String::trim)
                .filter(s -> !s.isEmpty())
                .toList();
    }

    static String design(String value) {
        String d = value.trim().toUpperCase(Locale.ROOT);
        if (!d.equals("A") && !d.equals("B")) {
            throw new IllegalArgumentException("SEARCH_DESIGN must be A or B: " + value);
        }
        return d;
    }

    static String hostname() {
        try {
            return InetAddress.getLocalHost().getHostName();
        } catch (Exception e) {
            return "localhost";
        }
    }
}
