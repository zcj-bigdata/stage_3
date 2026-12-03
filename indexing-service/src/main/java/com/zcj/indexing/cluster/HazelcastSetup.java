package com.zcj.indexing.cluster;

import com.hazelcast.config.Config;
import com.hazelcast.config.ExecutorConfig;
import com.hazelcast.config.IndexConfig;
import com.hazelcast.config.IndexType;
import com.hazelcast.config.JoinConfig;
import com.hazelcast.config.MapConfig;
import com.hazelcast.config.MultiMapConfig;
import com.hazelcast.config.QueueConfig;
import com.hazelcast.core.Hazelcast;
import com.hazelcast.core.HazelcastInstance;
import com.zcj.common.cluster.Shards;
import com.zcj.common.memindex.MemoryIndex;

/**
 * Hazelcast member configuration shared by the indexers.
 *
 * Members find each other with an explicit TCP/IP list ({@code HZ_MEMBERS}): multicast is
 * often blocked in lab networks and an explicit list makes the deployment reproducible.
 * Every coordination structure keeps one synchronous backup on another member, so the
 * loss of one node loses no task, owner or manifest entry.
 *
 * Only open-source structures are used (IMap, IQueue, MultiMap and transactions): since
 * Hazelcast 5.5 the CP Subsystem (FencedLock, IAtomicLong) requires the Enterprise edition.
 */
public final class HazelcastSetup {

    /** Synchronous backups of every coordination structure. */
    public static final int BACKUPS = 1;

    private HazelcastSetup() {
    }

    public static Config memberConfig(ClusterSettings settings) {
        Config config = new Config();
        config.setClusterName(settings.clusterName());
        config.setInstanceName(settings.workerId());
        config.setProperty("hazelcast.logging.type", "slf4j");
        config.setProperty("hazelcast.phone.home.enabled", "false");
        config.getMemberAttributeConfig().setAttribute("worker", settings.workerId());

        config.getNetworkConfig().setPort(settings.hazelcastPort()).setPortAutoIncrement(true);
        if (!settings.publicAddress().isBlank()) {
            config.getNetworkConfig().setPublicAddress(settings.publicAddress());
        }
        JoinConfig join = config.getNetworkConfig().getJoin();
        join.getMulticastConfig().setEnabled(false);
        join.getAutoDetectionConfig().setEnabled(false);
        join.getTcpIpConfig().setEnabled(true).setMembers(settings.members());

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

    public static HazelcastInstance start(ClusterSettings settings) {
        return Hazelcast.newHazelcastInstance(memberConfig(settings));
    }
}
