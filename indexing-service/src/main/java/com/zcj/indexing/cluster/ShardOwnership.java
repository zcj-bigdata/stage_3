package com.zcj.indexing.cluster;

import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.map.IMap;
import com.zcj.common.cluster.ShardOwner;
import com.zcj.common.cluster.Shards;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.TimeUnit;

/**
 * Which shards this indexer owns. Each shard has at most one owner, recorded in
 * {@link Shards#OWNERS_MAP} with a TTL that the owner renews; a shard whose owner stopped
 * becomes free when the TTL expires. Every acquisition gets a new epoch from
 * {@link Shards#EPOCHS_MAP}, which only grows, and the epoch fences publications: the
 * manifest never accepts a version from an older owner after a newer one published.
 *
 * Shards are balanced: each live indexer aims at {@code ceil(shards / live indexers)}
 * shards, so a new indexer takes free shards and an indexer above its share releases one
 * (between batches) for the others.
 */
public class ShardOwnership {

    private final ClusterSettings settings;
    private final IMap<Integer, ShardOwner> owners;
    private final IMap<Integer, Long> epochs;
    private final IMap<String, String> workers;
    /** Shards owned by this worker and the owner record that proves it. */
    private final ConcurrentSkipListMap<Integer, ShardOwner> owned = new ConcurrentSkipListMap<>();

    public ShardOwnership(HazelcastInstance hz, ClusterSettings settings) {
        this.settings = settings;
        this.owners = hz.getMap(Shards.OWNERS_MAP);
        this.epochs = hz.getMap(Shards.EPOCHS_MAP);
        this.workers = hz.getMap(Shards.WORKERS_MAP);
    }

    private long ttlMillis() {
        return settings.ownerTtl().toMillis();
    }

    /**
     * Heartbeat: announces this worker and renews the TTL of its shards. Detects shards
     * that were lost (TTL expired during a long pause, or taken by another worker).
     * Called often (every TTL/3) by its own thread, independently of the work loop.
     */
    public synchronized void heartbeat() {
        workers.put(settings.workerId(), settings.advertisedUrl(), ttlMillis(), TimeUnit.MILLISECONDS);
        for (Map.Entry<Integer, ShardOwner> entry : List.copyOf(owned.entrySet())) {
            ShardOwner current = owners.get(entry.getKey());
            if (entry.getValue().equals(current)) {
                owners.setTtl(entry.getKey(), ttlMillis(), TimeUnit.MILLISECONDS);
            } else {
                owned.remove(entry.getKey());
                System.out.printf("[INDEXING] %s lost shard %d (owner now %s)%n", settings.workerId(),
                        entry.getKey(), current == null ? "none" : current.worker() + "/epoch " + current.epoch());
            }
        }
    }

    /** Number of shards this worker should own, given the live indexers. */
    int targetShards() {
        int live = Math.max(1, workers.size());
        return (settings.shardCount() + live - 1) / live;
    }

    /**
     * Takes free shards up to the target. Returns the shards acquired in this call, which
     * the caller must synchronize with the manifest before processing them.
     */
    public synchronized List<Integer> acquireFree() {
        List<Integer> acquired = new ArrayList<>();
        int target = targetShards();
        int start = Math.floorMod(settings.workerId().hashCode(), settings.shardCount());
        for (int i = 0; i < settings.shardCount() && owned.size() < target; i++) {
            int shard = (start + i) % settings.shardCount();
            if (owned.containsKey(shard) || owners.containsKey(shard)) {
                continue;
            }
            ShardOwner me = new ShardOwner(settings.workerId(), settings.advertisedUrl(),
                    nextEpoch(shard), System.currentTimeMillis());
            if (owners.putIfAbsent(shard, me, ttlMillis(), TimeUnit.MILLISECONDS) == null) {
                owned.put(shard, me);
                acquired.add(shard);
                System.out.printf("[INDEXING] %s acquired shard %d (epoch %d)%n",
                        settings.workerId(), shard, me.epoch());
            }
        }
        return acquired;
    }

    /** Releases one shard if this worker owns more than its share. Called between batches. */
    public synchronized Integer releaseExtra() {
        if (owned.size() <= targetShards()) {
            return null;
        }
        Map.Entry<Integer, ShardOwner> last = owned.lastEntry();
        owned.remove(last.getKey());
        owners.remove(last.getKey(), last.getValue());
        System.out.printf("[INDEXING] %s released shard %d to rebalance%n", settings.workerId(), last.getKey());
        return last.getKey();
    }

    /** Releases everything on a clean shutdown, so other workers do not wait for the TTL. */
    public synchronized void releaseAll() {
        for (Map.Entry<Integer, ShardOwner> entry : owned.entrySet()) {
            owners.remove(entry.getKey(), entry.getValue());
        }
        owned.clear();
        workers.remove(settings.workerId());
    }

    /** Owner record of a shard of this worker, or null if it does not own it (any more). */
    public ShardOwner owner(int shard) {
        return owned.get(shard);
    }

    public List<Integer> ownedShards() {
        return List.copyOf(owned.keySet());
    }

    /** Snapshot of the ownership of every shard, for the status endpoint. */
    public Map<Integer, ShardOwner> allOwners() {
        return new TreeMap<>(owners);
    }

    public Map<String, String> liveWorkers() {
        return new TreeMap<>(workers);
    }

    /** Next epoch of a shard with a compare-and-set loop on an IMap (no CP Subsystem needed). */
    private long nextEpoch(int shard) {
        while (true) {
            Long current = epochs.get(shard);
            if (current == null) {
                if (epochs.putIfAbsent(shard, 1L) == null) {
                    return 1L;
                }
            } else if (epochs.replace(shard, current, current + 1)) {
                return current + 1;
            }
        }
    }
}
