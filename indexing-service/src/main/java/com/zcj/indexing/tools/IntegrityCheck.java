package com.zcj.indexing.tools;

import com.hazelcast.collection.IQueue;
import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.map.IMap;
import com.hazelcast.multimap.MultiMap;
import com.hazelcast.query.Predicates;
import com.zcj.common.RecordFile;
import com.zcj.common.cluster.BookPublication;
import com.zcj.common.cluster.InFlightTask;
import com.zcj.common.cluster.IndexTask;
import com.zcj.common.cluster.ShardVersion;
import com.zcj.common.cluster.Shards;
import com.zcj.common.cluster.SnapshotFiles;
import com.zcj.common.memindex.MemoryBook;
import com.zcj.common.memindex.MemoryIndex;
import com.zcj.common.memindex.PostingKey;

import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

/**
 * Reconciles the books that should be indexed with the index that search would use, after
 * (or during) a fault. Runs as a Hazelcast client from any computer.
 *
 * <pre>
 *   java -cp indexing-service/target/indexing-service-1.0.0.jar com.zcj.indexing.tools.IntegrityCheck \
 *        --design A --corpus docs/benchmarks/stage3/corpus-200.csv \
 *        --expected docs/benchmarks/stage3/A-2idx-r1/books.csv \
 *        --members 10.0.0.11,10.0.0.12 --out docs/benchmarks/stage3/A-2idx-r1/integrity-after.csv
 * </pre>
 *
 * Status of every expected book:
 * <ul>
 *   <li>{@code OK}: visible in the published index with the expected content (number of
 *       postings = distinct terms of its body, marker present, exactly once);</li>
 *   <li>{@code WRONG_CONTENT}: visible but with a different number of postings;</li>
 *   <li>{@code DUPLICATED}: visible in more than one shard (A) or with leftover postings of
 *       another generation (B);</li>
 *   <li>{@code INACCESSIBLE}: acknowledged, but no node can serve the snapshot of its shard
 *       right now (A): temporarily inaccessible, not lost;</li>
 *   <li>{@code MISSING}: acknowledged (published) but absent from the index: <b>data loss</b>;</li>
 *   <li>{@code QUEUED}, {@code IN_FLIGHT}: not acknowledged yet, still recorded: will be
 *       retried or resumed;</li>
 *   <li>{@code DEAD_LETTER}: failed too many times;</li>
 *   <li>{@code LOST_TASK}: not acknowledged and recorded nowhere (lost task).</li>
 * </ul>
 * The exit code is 2 if any book is MISSING, WRONG_CONTENT, DUPLICATED or LOST_TASK.
 */
public final class IntegrityCheck {

    enum Status { OK, WRONG_CONTENT, DUPLICATED, INACCESSIBLE, MISSING, QUEUED, IN_FLIGHT, DEAD_LETTER, LOST_TASK }

    record Finding(int bookId, Status status, String detail) {
    }

    /** What the index holds for one book. */
    record Seen(int postings, boolean marker, int copies, int shard) {
    }

    public static void main(String[] argv) throws Exception {
        System.exit(run(argv));
    }

    /** Runs the check; returns 0 if no book is lost, duplicated or wrong, 2 otherwise. */
    public static int run(String[] argv) throws Exception {
        Args args = new Args(argv);
        String design = args.get("design", "A").toUpperCase();
        Map<Integer, Corpus.Entry> corpus = new LinkedHashMap<>();
        for (Corpus.Entry e : Corpus.load(Path.of(args.required("corpus")))) {
            corpus.put(e.bookId(), e);
        }
        Set<Integer> expected = expectedBooks(args, corpus);
        int shards = args.getInt("shards", 4);
        Path out = Path.of(args.get("out", "integrity.csv"));
        if (out.toAbsolutePath().getParent() != null) {
            Files.createDirectories(out.toAbsolutePath().getParent());
        }

        HazelcastInstance hz = ClusterClient.connect(args);
        try {
            long checkedAt = System.currentTimeMillis();
            IMap<Integer, BookPublication> published = hz.getMap(Shards.PUBLISHED_BOOKS_MAP);
            Map<Integer, BookPublication> acknowledged = published.getAll(expected);

            Set<Integer> inaccessibleShards = new HashSet<>();
            Map<Integer, Seen> seen = design.equals("B")
                    ? readMemoryIndex(hz, acknowledged.keySet())
                    : readShardSnapshots(hz, shards, Files.createTempDirectory("integrity"), inaccessibleShards);

            Set<Integer> queued = queuedBooks(hz, shards);
            Set<Integer> inFlight = new HashSet<>();
            for (InFlightTask t : hz.<String, InFlightTask>getMap(Shards.IN_FLIGHT_MAP).values()) {
                inFlight.add(t.task().bookId());
            }
            Set<Integer> deadLetter = hz.<Integer, String>getMap(Shards.DEAD_LETTER_MAP).keySet();

            List<Finding> findings = new ArrayList<>();
            for (int bookId : expected) {
                findings.add(classify(bookId, corpus.get(bookId), acknowledged.get(bookId), seen.get(bookId),
                        inaccessibleShards.contains(Shards.shardOf(bookId, shards)),
                        queued.contains(bookId), inFlight.contains(bookId), deadLetter.contains(bookId)));
            }
            int members = hz.getCluster().getMembers().size();
            report(out, design, findings, checkedAt, members, inaccessibleShards, seen, expected);
            boolean loss = findings.stream().anyMatch(f -> f.status() == Status.MISSING
                    || f.status() == Status.WRONG_CONTENT || f.status() == Status.DUPLICATED
                    || f.status() == Status.LOST_TASK);
            return loss ? 2 : 0;
        } finally {
            hz.shutdown();
        }
    }

    static Finding classify(int bookId, Corpus.Entry expected, BookPublication ack, Seen seen, boolean inaccessible,
                            boolean queued, boolean inFlight, boolean deadLetter) {
        if (seen != null) {
            if (seen.copies() > 1) {
                return new Finding(bookId, Status.DUPLICATED, seen.copies() + " copies");
            }
            if (expected != null && (seen.postings() != expected.uniqueTerms() || !seen.marker())) {
                return new Finding(bookId, Status.WRONG_CONTENT,
                        seen.postings() + " postings, expected " + expected.uniqueTerms() + ", marker " + seen.marker());
            }
            return new Finding(bookId, Status.OK, ack == null ? "visible, publication record not found" : "");
        }
        if (ack != null) {
            return inaccessible
                    ? new Finding(bookId, Status.INACCESSIBLE, "shard " + ack.shard() + " has no reachable snapshot")
                    : new Finding(bookId, Status.MISSING, "acknowledged by " + ack.worker() + " in version "
                    + ack.version() + ", not in the index");
        }
        if (inFlight) {
            return new Finding(bookId, Status.IN_FLIGHT, "");
        }
        if (queued) {
            return new Finding(bookId, Status.QUEUED, "");
        }
        if (deadLetter) {
            return new Finding(bookId, Status.DEAD_LETTER, "");
        }
        return new Finding(bookId, Status.LOST_TASK, "not acknowledged, not queued, not in flight");
    }

    // ------------------------------------------------------------------ design A

    /** Downloads the published snapshot of every shard (from any holder) and reads its books. */
    static Map<Integer, Seen> readShardSnapshots(HazelcastInstance hz, int shards, Path tmp,
                                                 Set<Integer> inaccessible) throws Exception {
        IMap<Integer, ShardVersion> manifest = hz.getMap(Shards.MANIFEST_MAP);
        MultiMap<String, String> holders = hz.getMultiMap(Shards.SNAPSHOT_HOLDERS_MAP);
        Map<Integer, Seen> seen = new HashMap<>();
        for (int shard = 0; shard < shards; shard++) {
            ShardVersion v = manifest.get(shard);
            if (v == null) {
                continue;
            }
            List<String> sources = new ArrayList<>();
            sources.add(v.url());
            for (String h : holders.get(Shards.holderKey(shard, v.version()))) {
                sources.add(h + "/index/snapshots/" + shard + "/" + v.version());
            }
            Path file = tmp.resolve("shard-" + shard + "-v" + v.version() + ".db");
            boolean ok = false;
            for (String url : sources) {
                try {
                    SnapshotFiles.download(url, v.sha256(), file, Duration.ofSeconds(60));
                    ok = true;
                    break;
                } catch (Exception e) {
                    System.out.printf("[INTEGRITY] %s unavailable: %s%n", url, e.getMessage());
                }
            }
            if (!ok) {
                inaccessible.add(shard);
                continue;
            }
            try (Connection conn = DriverManager.getConnection("jdbc:sqlite:" + file);
                 Statement st = conn.createStatement();
                 ResultSet rs = st.executeQuery(
                         "SELECT b.book_id, (SELECT COUNT(*) FROM postings p WHERE p.book_id = b.book_id) FROM books b")) {
                List<int[]> rows = new ArrayList<>();
                while (rs.next()) {
                    rows.add(new int[]{rs.getInt(1), rs.getInt(2)});
                }
                try (PreparedStatement marker = conn.prepareStatement(
                        "SELECT COUNT(*) FROM postings WHERE book_id = ? AND term = ?")) {
                    for (int[] row : rows) {
                        marker.setInt(1, row[0]);
                        marker.setString(2, Corpus.marker(row[0]));
                        boolean hasMarker;
                        try (ResultSet m = marker.executeQuery()) {
                            hasMarker = m.next() && m.getInt(1) == 1;
                        }
                        int copies = seen.containsKey(row[0]) ? seen.get(row[0]).copies() + 1 : 1;
                        boolean rightShard = Shards.shardOf(row[0], shards) == shard;
                        seen.put(row[0], new Seen(row[1], hasMarker, rightShard ? copies : copies + 1, shard));
                    }
                }
            }
        }
        return seen;
    }

    // ------------------------------------------------------------------ design B

    /** Postings of the published generation of every acknowledged book, and leftovers of other generations. */
    static Map<Integer, Seen> readMemoryIndex(HazelcastInstance hz, Set<Integer> books) {
        IMap<Integer, MemoryBook> entries = hz.getMap(MemoryIndex.BOOKS_MAP);
        IMap<PostingKey, String> postings = hz.getMap(MemoryIndex.POSTINGS_MAP);
        MemoryIndex index = new MemoryIndex(hz);
        Map<Integer, Seen> seen = new HashMap<>();
        for (MemoryBook b : entries.getAll(books).values()) {
            int current = postings.keySet(Predicates.and(
                    Predicates.equal("__key.bookId", b.bookId()),
                    Predicates.equal("__key.generation", b.generation()))).size();
            int leftovers = postings.keySet(Predicates.and(
                    Predicates.equal("__key.bookId", b.bookId()),
                    Predicates.notEqual("__key.generation", b.generation()))).size();
            boolean marker;
            try {
                MemoryIndex.SearchResult r = index.search(Corpus.marker(b.bookId()), null, null, null, 0, 5,
                        Duration.ofSeconds(10));
                marker = r.total() == 1 && r.results().get(0).bookId() == b.bookId();
            } catch (Exception e) {
                marker = false;
            }
            seen.put(b.bookId(), new Seen(current, marker, leftovers > 0 ? 2 : 1, -1));
        }
        return seen;
    }

    // ------------------------------------------------------------------ inputs and report

    /** Books that should be indexed: the first column of {@code --expected}, or the whole corpus. */
    static Set<Integer> expectedBooks(Args args, Map<Integer, Corpus.Entry> corpus) throws Exception {
        String file = args.get("expected", "");
        if (file.isEmpty()) {
            return new java.util.TreeSet<>(corpus.keySet());
        }
        Set<Integer> ids = new java.util.TreeSet<>();
        for (String line : Files.readAllLines(Path.of(file))) {
            String[] f = line.split(",");
            // books.csv of a benchmark run: run_id,book_id,...; a plain list: book_id
            String id = f.length > 1 ? f[1] : f[0];
            if (id.matches("\\d+")) {
                ids.add(Integer.parseInt(id));
            }
        }
        return ids;
    }

    private static Set<Integer> queuedBooks(HazelcastInstance hz, int shards) {
        Set<Integer> ids = new HashSet<>();
        for (int shard = 0; shard < shards; shard++) {
            IQueue<IndexTask> q = hz.getQueue(Shards.taskQueue(shard));
            for (IndexTask t : q) {
                ids.add(t.bookId());
            }
        }
        return ids;
    }

    private static void report(Path out, String design, List<Finding> findings, long checkedAt, int members,
                               Set<Integer> inaccessibleShards, Map<Integer, Seen> seen, Set<Integer> expected)
            throws Exception {
        Files.deleteIfExists(out);
        RecordFile.append(out, "checked_at,design,book_id,status,detail");
        Map<Status, Integer> counts = new TreeMap<>();
        for (Status s : Status.values()) {
            counts.put(s, 0);
        }
        for (Finding f : findings) {
            counts.merge(f.status(), 1, Integer::sum);
            RecordFile.append(out, String.join(",", Instant.ofEpochMilli(checkedAt).toString(), design,
                    Integer.toString(f.bookId()), f.status().name(), "\"" + f.detail().replace("\"", "'") + "\""));
        }
        long unexpected = seen.keySet().stream().filter(id -> !expected.contains(id)).count();
        String summary = String.format("[INTEGRITY] %s design %s, %d members, %d expected books: %s; "
                        + "inaccessible shards %s; %d other books in the index%n",
                Instant.ofEpochMilli(checkedAt), design, members, findings.size(), counts, inaccessibleShards,
                unexpected);
        Files.writeString(Path.of(out + ".summary.txt"), summary);
        System.out.print(summary);
        System.out.println("[INTEGRITY] details in " + out.toAbsolutePath());
    }
}
