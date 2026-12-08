package com.zcj.common.cluster;

import com.hazelcast.config.Config;
import com.hazelcast.config.ExecutorConfig;
import com.hazelcast.config.IndexConfig;
import com.hazelcast.config.IndexType;
import com.hazelcast.config.JoinConfig;
import com.hazelcast.config.MapConfig;
import com.hazelcast.config.MultiMapConfig;
import com.hazelcast.config.QueueConfig;
import com.zcj.common.memindex.MemoryIndex;

import java.util.List;

/**
 * Hazelcast member configuration shared by every service of the cluster, so indexers and
 * search replicas agree on the cluster name, the discovery list and the configuration of
 * the coordination structures.
 *
 * Members find each other with an explicit TCP/IP list: multicast is often blocked in lab
 * networks and an explicit list makes the deployment reproducible. Every coordination
 * structure keeps one synchronous backup on another member, so the loss of one node loses
 * no task, owner or manifest entry.
 *
 * Search replicas join as <b>lite members</b>: they are full members of the cluster (they
 * read the maps, submit tasks and see the partition table) but they own no partition, so
 * adding or removing a search replica never moves index data or coordination entries.
 *
 * Only open-source structures are used (IMap, IQueue, MultiMap and transactions): since
 * Hazelcast 5.5 the CP Subsystem (FencedLock, IAtomicLong) requires the Enterprise edition.
 */
public final class HazelcastConfigs {

    /** Synchronous backups of every coordination structure. */
    public static final int BACKUPS = 1;

    private HazelcastConfigs() {
    }

    /**
     * @param clusterName   members only join a cluster with the same name
     * @param workerId      exposed as the member attribute {@code worker} (evidence)
     * @param port          first Hazelcast port tried by this member
     * @param publicAddress address announced to the other members (blank = automatic)
     * @param members       host[:port] of the members to contact when joining
     * @param liteMember    true for a member that holds no data (search replicas)
     */
    public static Config member(String clusterName, String workerId, int port, String publicAddress,
                                List<String> members, boolean liteMember) {
        Config config = new Config();
        config.setClusterName(clusterName);
        config.setInstanceName(workerId);
        config.setLiteMember(liteMember);
        config.setProperty("hazelcast.logging.type", "slf4j");
        config.setProperty("hazelcast.phone.home.enabled", "false");
        config.getMemberAttributeConfig().setAttribute("worker", workerId);
        config.getMemberAttributeConfig().setAttribute("role", liteMember ? "search" : "data");

        config.getNetworkConfig().setPort(port).setPortAutoIncrement(true);
        if (publicAddress != null && !publicAddress.isBlank()) {
            config.getNetworkConfig().setPublicAddress(publicAddress);
        }
        JoinConfig join = config.getNetworkConfig().getJoin();
        join.getMulticastConfig().setEnabled(false);
        join.getAutoDetectionConfig().setEnabled(false);
        join.getTcpIpConfig().setEnabled(true).setMembers(members);

        config.addMapConfig(new MapConfig("index-*").setBackupCount(BACKUPS).setAsyncBackupCount(0));
        // Design B: postings looked up by term (on the owner of the term's partition) and
        // removed by book and generation when a book is re-indexed
        config.addMapConfig(new MapConfig(MemoryIndex.POSTINGS_MAP)
                .setBackupCount(BACKUPS).setAsyncBackupCount(0)
                .addIndexConfig(new IndexConfig(IndexType.HASH, "__key.term"))
                .addIndexConfig(new IndexConfig(IndexType.HASH, "__key.bookId")));
        config.addExecutorConfig(new ExecutorConfig(MemoryIndex.EXECUTOR)
                .setPoolSize(Math.max(4, Runtime.getRuntime().availableProcessors())));
        config.addQueueConfig(new QueueConfig(Shards.TASK_QUEUE_PREFIX + "*").setBackupCount(BACKUPS));
        config.addMultiMapConfig(new MultiMapConfig(Shards.SNAPSHOT_HOLDERS_MAP)
                .setBackupCount(BACKUPS)
                .setValueCollectionType(MultiMapConfig.ValueCollectionType.SET));
        return config;
    }
}
