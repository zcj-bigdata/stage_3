package com.zcj.indexing.cluster;

import com.zcj.common.Config;

import java.net.InetAddress;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;

/**
 * Configuration of an indexer in cluster mode ({@code INDEXING_MODE=cluster}). Every value
 * comes from an environment variable, so a worker becomes an indexer, or changes host,
 * without source changes.
 *
 * <pre>
 *   WORKER_ID            id of this worker, used as evidence     (default: hostname-pid)
 *   PORT                 HTTP port                                (default: 7002)
 *   ADVERTISED_URL       URL other nodes use to reach this one    (default: http://hostname:PORT)
 *   HZ_CLUSTER_NAME      Hazelcast cluster name                   (default: zcj-search)
 *   HZ_MEMBERS           comma-separated host[:port] of members   (default: 127.0.0.1)
 *   HZ_PORT              Hazelcast port of this member            (default: 5701)
 *   HZ_PUBLIC_ADDRESS    address announced to the other members   (default: auto)
 *   INDEX_SHARDS         number of index shards                   (default: 4)
 *   SHARD_DIR            local folder of shards and snapshots     (default: data/shards)
 *   EVIDENCE_DIR         CSV log of executed tasks                (default: data/evidence)
 *   OWNER_TTL_SECONDS    shard ownership lease                    (default: 10)
 *   TASK_LEASE_SECONDS   time to acknowledge a taken task         (default: 120)
 *   INDEX_MAX_ATTEMPTS   deliveries before dead-lettering a task  (default: 5)
 *   PUBLISH_BATCH        max tasks per published version          (default: 20)
 *   DATALAKE_PATH        where documents are read                 (default: datalake)
 *   INDEXING_DESIGN      A = versioned shard copies, B = in-memory index (default: A)
 * </pre>
 */
public record ClusterSettings(
        String workerId,
        int port,
        String advertisedUrl,
        String clusterName,
        List<String> members,
        int hazelcastPort,
        String publicAddress,
        int shardCount,
        Path shardDir,
        Path evidenceDir,
        Duration ownerTtl,
        Duration taskLease,
        int maxAttempts,
        int publishBatch,
        Path datalakePath,
        String design
) {

    public static ClusterSettings fromEnvironment() {
        String host = hostname();
        int port = Config.port(Config.INDEXING_PORT);
        int shards = Config.getInt("INDEX_SHARDS", 4);
        if (shards <= 0) {
            throw new IllegalArgumentException("INDEX_SHARDS must be positive");
        }
        return new ClusterSettings(
                Config.get("WORKER_ID", host + "-" + ProcessHandle.current().pid()),
                port,
                Config.get("ADVERTISED_URL", "http://" + host + ":" + port),
                Config.get("HZ_CLUSTER_NAME", "zcj-search"),
                parseMembers(Config.get("HZ_MEMBERS", "127.0.0.1")),
                Config.getInt("HZ_PORT", 5701),
                Config.get("HZ_PUBLIC_ADDRESS", ""),
                shards,
                Path.of(Config.get("SHARD_DIR", "data/shards")),
                Path.of(Config.get("EVIDENCE_DIR", "data/evidence")),
                Duration.ofSeconds(Config.getInt("OWNER_TTL_SECONDS", 10)),
                Duration.ofSeconds(Config.getInt("TASK_LEASE_SECONDS", 120)),
                Config.getInt("INDEX_MAX_ATTEMPTS", 5),
                Config.getInt("PUBLISH_BATCH", 20),
                Path.of(Config.datalakePath()),
                design(Config.get("INDEXING_DESIGN", "A")));
    }

    static List<String> parseMembers(String value) {
        return Arrays.stream(value.split("[,\\s]+"))
                .map(String::trim)
                .filter(s -> !s.isEmpty())
                .toList();
    }

    static String hostname() {
        try {
            return InetAddress.getLocalHost().getHostName();
        } catch (Exception e) {
            return "localhost";
        }
    }

    /** Copy with other folders and port: used to start several workers in one test. */
    public ClusterSettings withWorker(String id, int newPort, Path base) {
        return new ClusterSettings(id, newPort, "http://127.0.0.1:" + newPort, clusterName, members,
                hazelcastPort, publicAddress, shardCount, base.resolve("shards"), base.resolve("evidence"),
                ownerTtl, taskLease, maxAttempts, publishBatch, datalakePath, design);
    }

    /** Copy with another design: used by the tests of design B. */
    public ClusterSettings withDesign(String newDesign) {
        return new ClusterSettings(workerId, port, advertisedUrl, clusterName, members, hazelcastPort,
                publicAddress, shardCount, shardDir, evidenceDir, ownerTtl, taskLease, maxAttempts,
                publishBatch, datalakePath, design(newDesign));
    }

    static String design(String value) {
        String d = value.trim().toUpperCase(java.util.Locale.ROOT);
        if (!d.equals("A") && !d.equals("B")) {
            throw new IllegalArgumentException("INDEXING_DESIGN must be A or B: " + value);
        }
        return d;
    }
}
