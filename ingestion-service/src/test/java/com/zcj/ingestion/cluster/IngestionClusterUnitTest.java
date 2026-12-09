package com.zcj.ingestion.cluster;

import com.zcj.common.GutenbergBook;
import com.zcj.common.cluster.DocumentRecord;
import com.zcj.common.cluster.DocumentReplicas;
import com.zcj.ingestion.CorpusSource;
import org.junit.jupiter.api.Test;

import java.nio.file.Path;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Ordinary build: replica placement, document records and the controlled corpus source. */
class IngestionClusterUnitTest {

    @Test
    void replicasAreSpreadOverTheLiveWorkersAndNeverOnTheSender() {
        Map<String, String> live = new LinkedHashMap<>();
        for (String w : List.of("w1", "w2", "w3", "w4")) {
            live.put(w, "http://" + w);
        }
        Map<String, Integer> firstChoice = new HashMap<>();
        for (int book = 1; book <= 4000; book++) {
            var order = IngestionWorker.candidates(book, live, "w1");
            assertEquals(3, order.size());
            assertTrue(order.stream().noneMatch(e -> e.getKey().equals("w1")));
            // deterministic: the same book always prefers the same nodes
            assertEquals(order, IngestionWorker.candidates(book, live, "w1"));
            firstChoice.merge(order.get(0).getKey(), 1, Integer::sum);
        }
        // about 1/3 each (4000 books): no worker gets every copy
        firstChoice.values().forEach(n -> assertTrue(n > 1000 && n < 1700, "unbalanced: " + firstChoice));
    }

    @Test
    void documentRecordTracksLiveHolders() {
        DocumentRecord r = new DocumentRecord(7, "h", "b", 10, "t", "w1", 1, 2,
                List.of(new DocumentRecord.Holder("w1", "u1")));
        DocumentRecord more = r.withHolder(new DocumentRecord.Holder("w2", "u2"));
        assertEquals(2, more.holders().size());
        assertEquals(more, more.withHolder(new DocumentRecord.Holder("w2", "u2")));
        assertEquals(List.of(new DocumentRecord.Holder("w2", "u2")), more.liveHolders(Set.of("w2")));
    }

    @Test
    void corpusSourceIsDeterministicAndMarksEveryBook() throws Exception {
        CorpusSource a = new CorpusSource(Path.of("..", "sample_data"), 100_000);
        CorpusSource b = new CorpusSource(Path.of("..", "sample_data"), 100_000);
        GutenbergBook.Parts p1 = a.fetchParts(100_003);
        assertEquals(DocumentReplicas.sha256(p1.body()), DocumentReplicas.sha256(b.fetchParts(100_003).body()));
        assertTrue(p1.body().endsWith("\n\n" + CorpusSource.marker(100_003) + "\n"));
        // book firstId + 5 is a copy of the same sample with another marker
        assertNotEquals(DocumentReplicas.sha256(p1.body()), DocumentReplicas.sha256(a.fetchParts(100_008).body()));
        assertEquals(p1.header(), a.fetchParts(100_008).header());
        assertEquals("zcjfrye", CorpusSource.marker(100_000));
    }
}
