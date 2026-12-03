package com.zcj.indexing.tools;

import com.zcj.common.Datalake;
import com.zcj.common.GutenbergBook;
import com.zcj.common.RecordFile;
import com.zcj.common.Tokenizer;
import com.zcj.common.cluster.SnapshotFiles;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Controlled corpus for the indexing benchmarks and integrity checks: copies of the five
 * sample books with synthetic ids, each with a unique marker word appended to its body.
 * Searching the marker must return exactly that book, which gives every book an exact
 * expected result (freshness probes, integrity checks, equivalence between designs).
 *
 * The corpus file ({@code corpus.csv}) records, per book, the expected content: number of
 * tokens, number of distinct terms (= postings of the book) and the sha256 of its body.
 */
public final class Corpus {

    public static final List<Integer> SAMPLES = List.of(11, 84, 98, 1342, 1661);
    static final String HEADER = "book_id,sample,marker,tokens,unique_terms,body_sha256";

    public record Entry(int bookId, int sample, String marker, int tokens, int uniqueTerms, String bodySha256) {
    }

    private Corpus() {
    }

    /** Marker word of a book: "zcj" followed by the id in base 26 with letters (a-z only). */
    public static String marker(int bookId) {
        StringBuilder sb = new StringBuilder();
        int n = bookId;
        do {
            sb.append((char) ('a' + n % 26));
            n /= 26;
        } while (n > 0);
        return "zcj" + sb.reverse();
    }

    /**
     * Writes {@code count} books with ids {@code firstId..firstId+count-1} into the datalake
     * (same layout and completion order as ingestion: body first, header last) and the
     * corpus file. Book {@code firstId + i} is a copy of sample {@code i mod 5}.
     */
    public static List<Entry> prepare(Path samplesDir, Datalake datalake, int firstId, int count, Path corpusFile)
            throws IOException {
        Map<Integer, GutenbergBook.Parts> samples = new LinkedHashMap<>();
        for (int s : SAMPLES) {
            samples.put(s, GutenbergBook.split(Files.readString(samplesDir.resolve("pg" + s + ".txt"))));
        }
        Files.deleteIfExists(corpusFile);
        if (corpusFile.toAbsolutePath().getParent() != null) {
            Files.createDirectories(corpusFile.toAbsolutePath().getParent());
        }
        RecordFile.append(corpusFile, HEADER);
        List<Entry> entries = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            int bookId = firstId + i;
            int sample = SAMPLES.get(i % SAMPLES.size());
            GutenbergBook.Parts parts = samples.get(sample);
            String marker = marker(bookId);
            String body = parts.body() + "\n\n" + marker + "\n";
            Files.createDirectories(datalake.rangeDir(bookId));
            Path bodyPath = datalake.bodyPath(bookId);
            Path tmp = bodyPath.resolveSibling(bodyPath.getFileName() + ".tmp");
            Files.writeString(tmp, body, StandardCharsets.UTF_8);
            SnapshotFiles.moveAtomically(tmp, bodyPath);
            Path headerPath = datalake.headerPath(bookId);
            tmp = headerPath.resolveSibling(headerPath.getFileName() + ".tmp");
            Files.writeString(tmp, parts.header(), StandardCharsets.UTF_8);
            SnapshotFiles.moveAtomically(tmp, headerPath);

            List<String> tokens = Tokenizer.tokenize(body);
            Entry e = new Entry(bookId, sample, marker, tokens.size(), new HashSet<>(tokens).size(),
                    SnapshotFiles.sha256(bodyPath));
            entries.add(e);
            RecordFile.append(corpusFile, e.bookId() + "," + e.sample() + "," + e.marker() + "," + e.tokens()
                    + "," + e.uniqueTerms() + "," + e.bodySha256());
        }
        return entries;
    }

    public static List<Entry> load(Path corpusFile) throws IOException {
        List<Entry> entries = new ArrayList<>();
        for (String line : Files.readAllLines(corpusFile)) {
            if (line.isBlank() || line.startsWith("book_id")) {
                continue;
            }
            String[] f = line.split(",");
            entries.add(new Entry(Integer.parseInt(f[0]), Integer.parseInt(f[1]), f[2],
                    Integer.parseInt(f[3]), Integer.parseInt(f[4]), f[5]));
        }
        return entries;
    }
}
