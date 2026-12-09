package com.zcj.ingestion;

import com.zcj.common.GutenbergBook;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * The controlled corpus of the Stage 3 experiments as a book source: book
 * {@code firstId + i} is a copy of sample {@code SAMPLES[i mod 5]} with a unique marker word
 * appended to its body. It produces exactly the documents of the indexing tool
 * {@code PrepareCorpus} (same header, same body, same sha256 as {@code corpus.csv}), but they
 * are <b>downloaded by the ingestion workers</b> instead of being written on every computer,
 * so the benchmark measures ingestion and the integrity check can compare checksums.
 *
 * Offline and deterministic: every worker produces the same bytes for a book, without
 * depending on the network of the lab. Enabled with {@code BOOK_SOURCE=corpus}.
 */
public class CorpusSource implements BookSource {

    /** Same samples and order as {@code com.zcj.indexing.tools.Corpus}. */
    public static final List<Integer> SAMPLES = List.of(11, 84, 98, 1342, 1661);

    private final Path samplesDir;
    private final int firstId;
    private final Map<Integer, GutenbergBook.Parts> samples = new LinkedHashMap<>();

    public CorpusSource(Path samplesDir, int firstId) throws IOException {
        this.samplesDir = samplesDir;
        this.firstId = firstId;
        for (int s : SAMPLES) {
            samples.put(s, GutenbergBook.split(Files.readString(samplesDir.resolve("pg" + s + ".txt"),
                    StandardCharsets.UTF_8)));
        }
    }

    /** Marker word of a book, identical to {@code Corpus.marker}: "zcj" + the id in base 26 (a-z). */
    public static String marker(int bookId) {
        StringBuilder sb = new StringBuilder();
        int n = bookId;
        do {
            sb.append((char) ('a' + n % 26));
            n /= 26;
        } while (n > 0);
        return "zcj" + sb.reverse();
    }

    @Override
    public GutenbergBook.Parts fetchParts(int bookId) throws IngestionException {
        if (bookId < firstId) {
            throw new IngestionException(IngestionException.Kind.NOT_FOUND,
                    "Book " + bookId + " is not in the corpus (first id " + firstId + ")");
        }
        GutenbergBook.Parts sample = samples.get(SAMPLES.get((bookId - firstId) % SAMPLES.size()));
        return new GutenbergBook.Parts(sample.header(), sample.body() + "\n\n" + marker(bookId) + "\n");
    }

    @Override
    public String fetch(int bookId) throws IngestionException {
        GutenbergBook.Parts parts = fetchParts(bookId);
        return parts.header() + "\n" + parts.body();
    }

    @Override
    public String describe() {
        return "controlled corpus from " + samplesDir.toAbsolutePath().normalize() + ", first id " + firstId;
    }
}
