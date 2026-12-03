package com.zcj.indexing.cluster;

import com.zcj.common.Database;
import com.zcj.common.cluster.SnapshotFiles;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Comparator;
import java.util.List;
import java.util.stream.Stream;

/**
 * Local copy of the shards owned by an indexer, and their snapshots.
 *
 * <pre>
 *   SHARD_DIR/shard-2.db                 working datamart of shard 2 (books, postings, index_state)
 *   SHARD_DIR/snapshots/shard-2-v7.db    published version 7 of shard 2 (immutable)
 * </pre>
 *
 * The working datamart records the version and the epoch it corresponds to in
 * {@code index_state}, in the same transaction as the books, so after a crash the
 * indexer knows exactly which published version its local copy contains.
 */
public class ShardStore {

    /** Snapshots kept per shard; older ones are deleted. */
    static final int KEEP_SNAPSHOTS = 3;

    private final Path root;

    public ShardStore(Path root) throws IOException {
        this.root = root;
        Files.createDirectories(root.resolve("snapshots"));
    }

    public Path workingFile(int shard) {
        return root.resolve("shard-" + shard + ".db");
    }

    public Path snapshotFile(int shard, long version) {
        return root.resolve("snapshots").resolve("shard-" + shard + "-v" + version + ".db");
    }

    /** Opens the working datamart of a shard, creating its tables if needed. */
    public Connection open(int shard) throws SQLException {
        Connection conn = Database.open(workingFile(shard).toString());
        Database.createSchema(conn);
        try (Statement st = conn.createStatement()) {
            st.execute("CREATE TABLE IF NOT EXISTS index_state (key TEXT PRIMARY KEY, value TEXT)");
        }
        return conn;
    }

    /** Version and epoch of the local copy: (0, 0) if the shard was never published here. */
    public record LocalState(long version, long epoch) {
    }

    public LocalState state(int shard) throws SQLException {
        if (!Files.exists(workingFile(shard))) {
            return new LocalState(0, 0);
        }
        try (Connection conn = open(shard)) {
            return state(conn);
        }
    }

    static LocalState state(Connection conn) throws SQLException {
        return new LocalState(readLong(conn, "version"), readLong(conn, "epoch"));
    }

    /** Records the version and epoch in the caller's transaction. */
    static void setState(Connection conn, long version, long epoch) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement(
                "INSERT OR REPLACE INTO index_state (key, value) VALUES (?, ?)")) {
            ps.setString(1, "version");
            ps.setString(2, Long.toString(version));
            ps.addBatch();
            ps.setString(1, "epoch");
            ps.setString(2, Long.toString(epoch));
            ps.addBatch();
            ps.executeBatch();
        }
    }

    private static long readLong(Connection conn, String key) throws SQLException {
        try (PreparedStatement ps = conn.prepareStatement("SELECT value FROM index_state WHERE key = ?")) {
            ps.setString(1, key);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? Long.parseLong(rs.getString(1)) : 0L;
            }
        }
    }

    /**
     * Writes an immutable, self-contained copy of the committed working datamart with
     * {@code VACUUM INTO} (a consistent snapshot even while WAL files exist) and returns it.
     */
    public Path snapshot(Connection conn, int shard, long version) throws SQLException, IOException {
        Path target = snapshotFile(shard, version);
        Path tmp = target.resolveSibling(target.getFileName() + ".tmp");
        Files.deleteIfExists(tmp);
        try (PreparedStatement ps = conn.prepareStatement("VACUUM INTO ?")) {
            ps.setString(1, tmp.toAbsolutePath().toString());
            ps.execute();
        }
        SnapshotFiles.moveAtomically(tmp, target);
        deleteOldSnapshots(shard, version);
        return target;
    }

    /**
     * Replaces the working datamart with a snapshot (taking over a shard, or catching up
     * after another indexer published). The caller must have no open connection to it.
     */
    public void install(int shard, Path snapshot) throws IOException {
        Path working = workingFile(shard);
        Path tmp = working.resolveSibling(working.getFileName() + ".installing");
        Files.copy(snapshot, tmp, java.nio.file.StandardCopyOption.REPLACE_EXISTING);
        Files.deleteIfExists(Path.of(working + "-wal"));
        Files.deleteIfExists(Path.of(working + "-shm"));
        SnapshotFiles.moveAtomically(tmp, working);
    }

    /** Deletes the working datamart (before rebuilding it from the documents). */
    public void reset(int shard) throws IOException {
        Path working = workingFile(shard);
        Files.deleteIfExists(working);
        Files.deleteIfExists(Path.of(working + "-wal"));
        Files.deleteIfExists(Path.of(working + "-shm"));
    }

    private void deleteOldSnapshots(int shard, long newest) throws IOException {
        String prefix = "shard-" + shard + "-v";
        try (Stream<Path> files = Files.list(root.resolve("snapshots"))) {
            List<Path> old = files
                    .filter(p -> p.getFileName().toString().startsWith(prefix)
                            && p.getFileName().toString().endsWith(".db"))
                    .sorted(Comparator.comparingLong(ShardStore::versionOf).reversed())
                    .skip(KEEP_SNAPSHOTS)
                    .filter(p -> versionOf(p) < newest)
                    .toList();
            for (Path p : old) {
                Files.deleteIfExists(p);
            }
        }
    }

    static long versionOf(Path snapshot) {
        String name = snapshot.getFileName().toString();
        try {
            return Long.parseLong(name.substring(name.lastIndexOf("-v") + 2, name.length() - 3));
        } catch (RuntimeException e) {
            return -1;
        }
    }

    public static long count(Connection conn, String sql) throws SQLException {
        try (Statement st = conn.createStatement(); ResultSet rs = st.executeQuery(sql)) {
            rs.next();
            return rs.getLong(1);
        }
    }
}
