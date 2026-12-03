package com.zcj.indexing.tools;

import com.zcj.common.Database;
import com.zcj.common.Datalake;
import com.zcj.common.Tokenizer;
import com.zcj.common.cluster.BookPublication;
import com.zcj.indexing.BookIndexer;
import org.junit.jupiter.api.Test;

import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Corpus, result parsing and integrity classification, without a cluster. */
class ToolsTest {

    @Test
    void markersAreSingleUniqueTokens() {
        Set<String> markers = new HashSet<>();
        for (int id = 100_000; id < 101_000; id++) {
            String m = Corpus.marker(id);
            assertEquals(List.of(m), Tokenizer.tokenize("x " + m + " y").subList(1, 2));
            assertTrue(markers.add(m));
        }
    }

    @Test
    void corpusRecordsTheContentTheIndexerWillProduce() throws Exception {
        Path dir = Files.createTempDirectory("corpus");
        Datalake datalake = new Datalake(dir.resolve("datalake"));
        List<Corpus.Entry> entries = Corpus.prepare(Path.of("..", "sample_data"), datalake, 100_000, 6,
                dir.resolve("corpus.csv"));
        assertEquals(entries, Corpus.load(dir.resolve("corpus.csv")));
        assertEquals(1342, entries.get(3).sample());
        assertEquals(11, entries.get(5).sample());   // wraps around the five samples

        try (Connection conn = Database.open(dir.resolve("check.db").toString())) {
            Database.createSchema(conn);
            for (Corpus.Entry e : entries) {
                BookIndexer.IndexResult r = BookIndexer.indexBook(conn, datalake, e.bookId());
                assertEquals(e.uniqueTerms(), r.uniqueTerms(), "postings of book " + e.bookId());
                assertEquals(e.tokens(), r.totalTokens());
            }
        }
    }

    @Test
    void parsesTheStage2SearchContractAndPercentiles() {
        assertEquals(List.of(1342, 98), IndexBenchmark.bookIds(
                "{\"total\":2,\"results\":[{\"book_id\":1342,\"hits\":3},{\"book_id\":98,\"hits\":1}]}"));
        assertEquals(List.of(), IndexBenchmark.bookIds("{\"total\":0,\"results\":[]}"));
        List<Long> v = List.of(10L, 20L, 30L, 40L, 100L);
        assertEquals(30, IndexBenchmark.percentile(v, 50));
        assertEquals(100, IndexBenchmark.percentile(v, 95));
        assertEquals(-1, IndexBenchmark.percentile(List.of(), 95));
    }

    @Test
    void integrityDistinguishesLossFromPendingAndInaccessibleWork() {
        Corpus.Entry e = new Corpus.Entry(100_003, 1342, "zcjx", 1000, 500, "sha");
        BookPublication ack = new BookPublication(100_003, 3, 4, "t", "w1", 0, 0);
        IntegrityCheck.Seen good = new IntegrityCheck.Seen(500, true, 1, 3);

        assertEquals(IntegrityCheck.Status.OK, status(e, ack, good, false, false, false, false));
        assertEquals(IntegrityCheck.Status.WRONG_CONTENT,
                status(e, ack, new IntegrityCheck.Seen(499, true, 1, 3), false, false, false, false));
        assertEquals(IntegrityCheck.Status.DUPLICATED,
                status(e, ack, new IntegrityCheck.Seen(500, true, 2, 3), false, false, false, false));
        assertEquals(IntegrityCheck.Status.MISSING, status(e, ack, null, false, false, false, false));
        assertEquals(IntegrityCheck.Status.INACCESSIBLE, status(e, ack, null, true, false, false, false));
        assertEquals(IntegrityCheck.Status.QUEUED, status(e, null, null, false, true, false, false));
        assertEquals(IntegrityCheck.Status.IN_FLIGHT, status(e, null, null, false, true, true, false));
        assertEquals(IntegrityCheck.Status.DEAD_LETTER, status(e, null, null, false, false, false, true));
        assertEquals(IntegrityCheck.Status.LOST_TASK, status(e, null, null, false, false, false, false));
    }

    private static IntegrityCheck.Status status(Corpus.Entry e, BookPublication ack, IntegrityCheck.Seen seen,
                                                boolean inaccessible, boolean queued, boolean inFlight, boolean dead) {
        return IntegrityCheck.classify(e.bookId(), e, ack, seen, inaccessible, queued, inFlight, dead).status();
    }
}
