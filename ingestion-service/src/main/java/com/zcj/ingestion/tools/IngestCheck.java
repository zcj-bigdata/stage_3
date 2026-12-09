package com.zcj.ingestion.tools;

import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.map.IMap;
import com.zcj.common.GutenbergBook;
import com.zcj.common.RecordFile;
import com.zcj.common.cluster.BookPublication;
import com.zcj.common.cluster.DocumentRecord;
import com.zcj.common.cluster.DocumentReplicas;
import com.zcj.common.cluster.Ingest;
import com.zcj.common.cluster.Shards;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

/**
 * Data integrity of the ingested documents (section 5.3 of the statement): for every book of a
 * range, whether it was confirmed, how many copies exist and are reachable, and whether every
 * reachable copy has the confirmed checksums (and, with {@code --corpus}, the expected sha256
 * of the controlled corpus). Run it before, during and after a fault.
 *
 * <pre>
 *   deploy/ingest-tool.sh IngestCheck --cluster zcj-lab-A --members 10.0.0.11:5701 \
 *        --first-id 200000 --books 200 [--corpus docs/benchmarks/stage3/corpus-200000-200.csv] \
 *        [--replicas 2] --out docs/benchmarks/stage3/ING-fault1-r1/ingest-integrity-after.csv
 * </pre>
 *
 * Status per book:
 * <pre>
 *   OK                confirmed, every live copy valid, at least --replicas live copies
 *   UNDER_REPLICATED  confirmed and valid, but fewer live copies than --replicas (a node is down)
 *   UNAVAILABLE       confirmed, but no holder can serve a copy now (temporary or permanent loss)
 *   CORRUPT           a copy differs from the confirmed checksums, or from the expected corpus
 *   DEAD_LETTER       the task failed permanently
 *   MISSING           never confirmed
 * </pre>
 * The {@code indexed} column tells whether the book was published by an indexer.
 */
public final class IngestCheck {

    public static void main(String[] argv) throws Exception {
        Args args = new Args(argv);
        int firstId = args.getInt("first-id", 200_000);
        int count = args.getInt("books", 200);
        int replicas = args.getInt("replicas", 2);
        Path out = Path.of(args.get("out", "ingest-integrity.csv"));
        Map<Integer, String> expected = new HashMap<>();
        if (!args.get("corpus", "").isEmpty()) {
            for (String line : Files.readAllLines(Path.of(args.get("corpus", "")))) {
                String[] f = line.split(",");
                if (f.length >= 6 && !f[0].equals("book_id")) {
                    expected.put(Integer.parseInt(f[0]), f[5]);
                }
            }
        }
        if (out.toAbsolutePath().getParent() != null) {
            Files.createDirectories(out.toAbsolutePath().getParent());
        }
        Files.deleteIfExists(out);
        RecordFile.append(out, "book_id,status,ingested_by,holders,live_holders,valid_copies,checked_at,indexed,detail");

        HazelcastInstance hz = ClusterClient.connect(args);
        try {
            IMap<Integer, DocumentRecord> documents = hz.getMap(Ingest.DOCUMENTS_MAP);
            IMap<Integer, String> deadLetter = hz.getMap(Ingest.DEAD_LETTER_MAP);
            IMap<Integer, BookPublication> published = hz.getMap(Shards.PUBLISHED_BOOKS_MAP);
            Set<String> live = hz.<String, String>getMap(Ingest.WORKERS_MAP).keySet();
            Map<String, Integer> totals = new TreeMap<>();
            for (int id = firstId; id < firstId + count; id++) {
                DocumentRecord r = documents.get(id);
                String status;
                String detail = "";
                int liveHolders = 0;
                int valid = 0;
                if (r == null) {
                    status = deadLetter.containsKey(id) ? "DEAD_LETTER" : "MISSING";
                    detail = deadLetter.getOrDefault(id, "");
                } else {
                    liveHolders = r.liveHolders(live).size();
                    boolean corrupt = expected.containsKey(id) && !expected.get(id).equals(r.bodySha256());
                    if (corrupt) {
                        detail = "confirmed sha256 differs from the corpus";
                    }
                    for (DocumentRecord.Holder h : r.holders()) {
                        try {
                            GutenbergBook.Parts parts = DocumentReplicas.download(h.url(), id, Duration.ofSeconds(10));
                            if (DocumentReplicas.matches(r, parts)) {
                                valid++;
                            } else {
                                corrupt = true;
                                detail = "copy on " + h.worker() + " has another checksum";
                            }
                        } catch (Exception e) {
                            // unreachable holder: counted as not valid now
                        }
                    }
                    if (corrupt) {
                        status = "CORRUPT";
                    } else if (valid == 0) {
                        status = "UNAVAILABLE";
                    } else if (valid < replicas) {
                        status = "UNDER_REPLICATED";
                    } else {
                        status = "OK";
                    }
                }
                totals.merge(status, 1, Integer::sum);
                RecordFile.append(out, String.join(",", Integer.toString(id), status,
                        r == null ? "" : r.ingestedBy(),
                        r == null ? "" : String.join(" ", r.holders().stream().map(DocumentRecord.Holder::worker).toList()),
                        Integer.toString(liveHolders), Integer.toString(valid), Long.toString(System.currentTimeMillis()),
                        Boolean.toString(published.containsKey(id)), detail.replace(',', ';')));
            }
            long indexed = 0;
            for (int id = firstId; id < firstId + count; id++) {
                if (published.containsKey(id)) {
                    indexed++;
                }
            }
            System.out.printf("[INGEST-CHECK] books %d-%d: %s; indexed %d; live ingestion workers %s; written %s%n",
                    firstId, firstId + count - 1, totals, indexed, List.copyOf(live), out.toAbsolutePath());
        } finally {
            hz.shutdown();
        }
    }
}
