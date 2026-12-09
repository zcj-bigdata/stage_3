package com.zcj.ingestion.cluster;

import com.zcj.common.Config;

import java.net.InetAddress;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;

/**
 * Configuration of an ingestion worker in cluster mode ({@code INGESTION_MODE=cluster}).
 * Every value comes from an environment variable, so any computer becomes an ingestion
 * worker, or stops being one, without source changes.
 *
 * <pre>
 *   WORKER_ID              id of this worker, used as evidence       (default: ing-hostname)
 *   PORT                   HTTP port                                  (default: 7001)
 *   ADVERTISED_URL         URL other nodes use to reach this one      (default: http://hostname:PORT)
 *   HZ_CLUSTER_NAME        Hazelcast cluster name (same as indexers)  (default: zcj-search)
 *   HZ_MEMBERS             comma-separated host[:port] of members     (default: 127.0.0.1)
 *   HZ_PORT                Hazelcast port of this member              (default: 5701)
 *   HZ_PUBLIC_ADDRESS      address announced to the other members     (default: auto)
 *   INGEST_LITE_MEMBER     true = holds no Hazelcast partition        (default: true)
 *   INDEX_SHARDS           number of index shards (same as indexers)  (default: 4)
 *   INGEST_THREADS         books downloaded at the same time          (default: 4)
 *   INGEST_REPLICAS        nodes that keep a copy of every document   (default: 2)
 *   INGEST_LEASE_SECONDS   time to finish a taken task                (default: 60)
 *   INGEST_MAX_ATTEMPTS    deliveries before dead-lettering a task    (default: 5)
 *   WORKER_TTL_SECONDS     heartbeat lease of a live worker           (default: 10)
 *   DATALAKE_PATH          local datalake of this worker              (default: datalake)
 *   EVIDENCE_DIR           CSV log of executed tasks                  (default: data/evidence)
 *   BOOK_SOURCE / SAMPLE_DATA / GUTENBERG_URL / CORPUS_FIRST_ID      where books come from (App)
 * </pre>
 */
public record IngestionClusterSettings(
        String workerId,
        int port,
        String advertisedUrl,
        String clusterName,
        List<String> members,
        int hazelcastPort,
        String publicAddress,
        boolean liteMember,
        int shardCount,
        int threads,
        int replicas,
        Duration taskLease,
        int maxAttempts,
        Duration workerTtl,
        Path datalakePath,
        Path evidenceDir
) {

    public static IngestionClusterSettings fromEnvironment() {
        String host = hostname();
        int port = Config.port(Config.INGESTION_PORT);
        IngestionClusterSettings s = new IngestionClusterSettings(
                Config.get("WORKER_ID", "ing-" + host),
                port,
                Config.get("ADVERTISED_URL", "http://" + host + ":" + port),
                Config.get("HZ_CLUSTER_NAME", "zcj-search"),
                parseMembers(Config.get("HZ_MEMBERS", "127.0.0.1")),
                Config.getInt("HZ_PORT", 5701),
                Config.get("HZ_PUBLIC_ADDRESS", ""),
                Boolean.parseBoolean(Config.get("INGEST_LITE_MEMBER", "true")),
                Config.getInt("INDEX_SHARDS", 4),
                Config.getInt("INGEST_THREADS", 4),
                Config.getInt("INGEST_REPLICAS", 2),
                Duration.ofSeconds(Config.getInt("INGEST_LEASE_SECONDS", 60)),
                Config.getInt("INGEST_MAX_ATTEMPTS", 5),
                Duration.ofSeconds(Config.getInt("WORKER_TTL_SECONDS", 10)),
                Path.of(Config.datalakePath()),
                Path.of(Config.get("EVIDENCE_DIR", "data/evidence")));
        s.validate();
        return s;
    }

    void validate() {
        if (shardCount <= 0 || threads <= 0 || replicas <= 0 || maxAttempts <= 0) {
            throw new IllegalArgumentException(
                    "INDEX_SHARDS, INGEST_THREADS, INGEST_REPLICAS and INGEST_MAX_ATTEMPTS must be positive");
        }
    }

    static List<String> parseMembers(String value) {
        return Arrays.stream(value.split("[,\\s]+")).map(String::trim).filter(s -> !s.isEmpty()).toList();
    }

    static String hostname() {
        try {
            return InetAddress.getLocalHost().getHostName();
        } catch (Exception e) {
            return "localhost";
        }
    }

    /** Copy for another worker in the same JVM (tests). */
    public IngestionClusterSettings withWorker(String id, int newPort, Path base) {
        return new IngestionClusterSettings(id, newPort, "http://127.0.0.1:" + newPort, clusterName, members,
                hazelcastPort, publicAddress, liteMember, shardCount, threads, replicas, taskLease, maxAttempts,
                workerTtl, base.resolve("datalake"), base.resolve("evidence"));
    }

    /** Copy with other timing (tests of expiry and failure). */
    public IngestionClusterSettings withTiming(Duration lease, Duration ttl) {
        return new IngestionClusterSettings(workerId, port, advertisedUrl, clusterName, members, hazelcastPort,
                publicAddress, liteMember, shardCount, threads, replicas, lease, maxAttempts, ttl, datalakePath,
                evidenceDir);
    }
}
