package com.zcj.common.cluster;

import java.io.Serializable;

/**
 * One published version of a shard: the entry of the manifest ({@link Shards#MANIFEST_MAP}).
 *
 * A search replica is ready for a shard when it has loaded the snapshot of the version
 * in the manifest (or a newer one) and checked its {@code sha256}.
 *
 * @param shard       shard number
 * @param version     increases by one with every publication of the shard
 * @param epoch       ownership epoch of the indexer that published it (fencing: a version
 *                    from an older epoch is never accepted after a newer one)
 * @param worker      id of the indexer that published it
 * @param url         where the snapshot can be downloaded:
 *                    {@code GET <url>} returns the SQLite file
 * @param sha256      checksum of the snapshot file
 * @param bytes       size of the snapshot file
 * @param books       number of books in the shard
 * @param postings    number of postings in the shard
 * @param publishedAt epoch milliseconds of the publication
 */
public record ShardVersion(
        int shard,
        long version,
        long epoch,
        String worker,
        String url,
        String sha256,
        long bytes,
        int books,
        long postings,
        long publishedAt
) implements Serializable {

    /**
     * Whether this version may replace {@code current} in the manifest: a newer epoch always
     * wins (the shard has a new owner), and within one epoch the version must grow.
     */
    public boolean supersedes(ShardVersion current) {
        if (current == null) {
            return true;
        }
        if (epoch != current.epoch) {
            return epoch > current.epoch;
        }
        return version > current.version;
    }
}
