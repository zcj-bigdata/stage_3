package com.zcj.common.cluster;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ShardVersionTest {

    private static ShardVersion v(long version, long epoch) {
        return new ShardVersion(2, version, epoch, "w", "http://x", "abc", 10, 1, 1, 0);
    }

    @Test
    void versionsGrowWithinAnEpoch() {
        assertTrue(v(1, 1).supersedes(null));
        assertTrue(v(2, 1).supersedes(v(1, 1)));
        assertFalse(v(1, 1).supersedes(v(1, 1)));
        assertFalse(v(1, 1).supersedes(v(2, 1)));
    }

    @Test
    void aNewerOwnerWinsAndAnOlderOwnerIsFencedOff() {
        assertTrue(v(3, 2).supersedes(v(5, 1)));    // new owner, even with a lower version number
        assertFalse(v(9, 1).supersedes(v(3, 2)));   // a slow old owner cannot overwrite it
    }

    @Test
    void booksArePartitionedByIdModuloShards() {
        assertEquals(2, Shards.shardOf(1342, 4));
        assertEquals(3, Shards.shardOf(11, 4));
        assertEquals("index-tasks-3", Shards.taskQueue(3));
        assertEquals("1:7", Shards.holderKey(1, 7));
        assertThrows(IllegalArgumentException.class, () -> Shards.shardOf(1, 0));
    }
}
