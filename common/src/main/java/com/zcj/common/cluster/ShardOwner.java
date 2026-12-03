package com.zcj.common.cluster;

import java.io.Serializable;

/**
 * Current owner of a shard ({@link Shards#OWNERS_MAP}). The entry has a TTL that the owner
 * renews while it is alive; if the owner stops, the entry expires and another indexer can
 * take the shard with a higher epoch.
 *
 * @param worker     id of the indexer
 * @param url        base URL of that indexer
 * @param epoch      ownership epoch, unique and increasing per shard
 * @param acquiredAt epoch milliseconds when the shard was taken
 */
public record ShardOwner(String worker, String url, long epoch, long acquiredAt) implements Serializable {
}
