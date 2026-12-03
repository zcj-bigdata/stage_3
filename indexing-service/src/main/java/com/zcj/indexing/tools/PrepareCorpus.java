package com.zcj.indexing.tools;

import com.zcj.common.Datalake;

import java.nio.file.Path;
import java.util.List;

/**
 * Writes the controlled corpus into a datalake folder.
 *
 * <pre>
 *   java -cp indexing-service/target/indexing-service-1.0.0.jar com.zcj.indexing.tools.PrepareCorpus \
 *        --datalake datalake --books 200 --first-id 100000 --corpus docs/benchmarks/stage3/corpus-200.csv
 * </pre>
 *
 * Each benchmark run should use ids never indexed before in the cluster (another
 * {@code --first-id}), or a freshly started cluster, so that every book is a new update.
 */
public final class PrepareCorpus {

    public static void main(String[] argv) throws Exception {
        Args args = new Args(argv);
        Path datalake = Path.of(args.get("datalake", "datalake"));
        int books = args.getInt("books", 200);
        int firstId = args.getInt("first-id", 100_000);
        Path corpus = Path.of(args.get("corpus", "corpus.csv"));
        List<Corpus.Entry> entries = Corpus.prepare(Path.of(args.get("samples", "sample_data")),
                new Datalake(datalake), firstId, books, corpus);
        long postings = entries.stream().mapToLong(Corpus.Entry::uniqueTerms).sum();
        System.out.printf("%d books (ids %d-%d) written to %s; %d expected postings; corpus file %s%n",
                entries.size(), firstId, firstId + books - 1, datalake.toAbsolutePath(), postings,
                corpus.toAbsolutePath());
    }
}
