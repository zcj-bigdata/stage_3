package com.zcj.indexing.cluster;

import com.zcj.common.GutenbergBook;
import com.zcj.common.cluster.ShardVersion;
import com.zcj.common.cluster.SnapshotFiles;
import com.zcj.indexing.BookIndexer;
import org.junit.jupiter.api.Test;

import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Local shard copies: version bookkeeping, snapshots and installing a snapshot on another node. */
class ShardStoreTest {

    private static final Path SAMPLES = Path.of("..", "sample_data");

    private static void index(Connection conn, int bookId, int sample) throws Exception {
        GutenbergBook.Parts parts = GutenbergBook.split(Files.readString(SAMPLES.resolve("pg" + sample + ".txt")));
        BookIndexer.indexPartsInTransaction(conn, bookId, parts.header(), parts.body(), "mem:" + bookId);
    }

    private static int darcyHits(Connection conn, int bookId) throws Exception {
        try (PreparedStatement ps = conn.prepareStatement(
                "SELECT positions FROM postings WHERE term = 'darcy' AND book_id = ?")) {
            ps.setInt(1, bookId);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? rs.getString(1).split(",").length : 0;
            }
        }
    }

    @Test
    void versionIsCommittedWithTheBooksAndTravelsInTheSnapshot() throws Exception {
        ShardStore owner = new ShardStore(Files.createTempDirectory("shard-owner"));
        assertEquals(new ShardStore.LocalState(0, 0), owner.state(2));

        Path snapshot;
        try (Connection conn = owner.open(2)) {
            conn.setAutoCommit(false);
            index(conn, 1342, 1342);
            index(conn, 98, 98);
            ShardStore.setState(conn, 1, 7);
            conn.commit();
            conn.setAutoCommit(true);
            snapshot = owner.snapshot(conn, 2, 1);
        }
        assertEquals(new ShardStore.LocalState(1, 7), owner.state(2));
        assertTrue(Files.isRegularFile(snapshot));
        assertEquals(64, SnapshotFiles.sha256(snapshot).length());

        // Another node installs the snapshot and sees exactly the same state
        ShardStore other = new ShardStore(Files.createTempDirectory("shard-other"));
        other.install(2, snapshot);
        assertEquals(new ShardStore.LocalState(1, 7), other.state(2));
        try (Connection conn = other.open(2)) {
            assertEquals(2, ShardStore.count(conn, "SELECT COUNT(*) FROM books"));
            assertEquals(432, darcyHits(conn, 1342));
        }
    }

    @Test
    void rolledBackBatchLeavesVersionAndBooksUnchanged() throws Exception {
        ShardStore store = new ShardStore(Files.createTempDirectory("shard-rollback"));
        try (Connection conn = store.open(0)) {
            conn.setAutoCommit(false);
            index(conn, 84, 84);
            ShardStore.setState(conn, 1, 1);
            conn.commit();

            index(conn, 11, 11);
            ShardStore.setState(conn, 2, 1);
            conn.rollback();
            conn.setAutoCommit(true);
            assertEquals(1, ShardStore.count(conn, "SELECT COUNT(*) FROM books"));
        }
        assertEquals(new ShardStore.LocalState(1, 1), store.state(0));
    }

    @Test
    void onlyTheLastSnapshotsAreKept() throws Exception {
        ShardStore store = new ShardStore(Files.createTempDirectory("shard-keep"));
        try (Connection conn = store.open(1)) {
            for (long v = 1; v <= 5; v++) {
                store.snapshot(conn, 1, v);
            }
        }
        assertFalse(Files.exists(store.snapshotFile(1, 1)));
        assertFalse(Files.exists(store.snapshotFile(1, 2)));
        assertTrue(Files.exists(store.snapshotFile(1, 3)));
        assertTrue(Files.exists(store.snapshotFile(1, 5)));
        assertEquals(5, ShardStore.versionOf(store.snapshotFile(1, 5)));
    }

    @Test
    void localCopyMatchesThePublishedVersionOnlyWithTheSameEpoch() {
        ShardVersion published = new ShardVersion(0, 4, 2, "w", "u", "s", 1, 1, 1, 0);
        assertTrue(ShardIndexer.matches(new ShardStore.LocalState(4, 2), published));
        assertFalse(ShardIndexer.matches(new ShardStore.LocalState(4, 1), published));   // same number, other owner
        assertFalse(ShardIndexer.matches(new ShardStore.LocalState(3, 2), published));
        assertTrue(ShardIndexer.matches(new ShardStore.LocalState(0, 0), null));
        assertFalse(ShardIndexer.matches(new ShardStore.LocalState(1, 1), null));
    }
}
