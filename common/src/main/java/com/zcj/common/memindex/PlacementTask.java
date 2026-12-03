package com.zcj.common.memindex;

import com.hazelcast.cluster.Member;
import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.core.HazelcastInstanceAware;
import com.hazelcast.map.IMap;
import com.hazelcast.map.LocalMapStats;
import com.hazelcast.partition.Partition;

import java.io.Serializable;
import java.util.concurrent.Callable;

/**
 * Runs on every member ({@code submitToAllMembers}) and reports what that member stores:
 * the partitions it owns and how many primary and backup entries of the index it holds.
 * The sums over all members show the cost of the data replicas (backups).
 */
public class PlacementTask implements Callable<PlacementTask.MemberPlacement>, HazelcastInstanceAware, Serializable {

    public record MemberPlacement(
            String member,
            String address,
            int partitionsOwned,
            long postingsPrimary,
            long postingsBackup,
            long booksPrimary,
            long booksBackup,
            long postingsHeapBytes,
            long jvmUsedBytes
    ) implements Serializable {
    }

    private transient HazelcastInstance hz;

    @Override
    public void setHazelcastInstance(HazelcastInstance hazelcastInstance) {
        this.hz = hazelcastInstance;
    }

    @Override
    public MemberPlacement call() {
        Member me = hz.getCluster().getLocalMember();
        int owned = 0;
        for (Partition p : hz.getPartitionService().getPartitions()) {
            if (me.equals(p.getOwner())) {
                owned++;
            }
        }
        IMap<PostingKey, String> postings = hz.getMap(MemoryIndex.POSTINGS_MAP);
        IMap<Integer, MemoryBook> books = hz.getMap(MemoryIndex.BOOKS_MAP);
        LocalMapStats p = postings.getLocalMapStats();
        LocalMapStats b = books.getLocalMapStats();
        Runtime rt = Runtime.getRuntime();
        return new MemberPlacement(MemoryIndex.memberName(me), me.getAddress().toString(), owned,
                p.getOwnedEntryCount(), p.getBackupEntryCount(),
                b.getOwnedEntryCount(), b.getBackupEntryCount(),
                p.getOwnedEntryMemoryCost() + p.getBackupEntryMemoryCost(),
                rt.totalMemory() - rt.freeMemory());
    }
}
