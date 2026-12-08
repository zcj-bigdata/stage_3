package com.zcj.indexing.cluster;

import com.hazelcast.config.Config;
import com.hazelcast.core.Hazelcast;
import com.hazelcast.core.HazelcastInstance;
import com.zcj.common.cluster.HazelcastConfigs;

/**
 * Hazelcast member configuration of the indexers: data members of the cluster. The
 * configuration itself is in {@link HazelcastConfigs} (common), shared with the search
 * replicas, which join the same cluster as lite members.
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
    public static final int BACKUPS = HazelcastConfigs.BACKUPS;

    private HazelcastSetup() {
    }

    public static Config memberConfig(ClusterSettings settings) {
        return HazelcastConfigs.member(settings.clusterName(), settings.workerId(), settings.hazelcastPort(),
                settings.publicAddress(), settings.members(), false);
    }

    public static HazelcastInstance start(ClusterSettings settings) {
        return Hazelcast.newHazelcastInstance(memberConfig(settings));
    }
}
