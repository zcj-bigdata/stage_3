package com.zcj.search.benchmark;

import com.zcj.common.Tokenizer;

import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;

/**
 * Selectivity of the queries of {@link SearchScalingBenchmark} at every datamart size: how
 * many books match, how many postings the query reads and how many positions the Stage 2
 * search has to count. It explains the times of the benchmark (work per query).
 *
 * <pre>
 *   ./mvnw -q -pl search-service -am test-compile exec:exec \
 *     -Dbenchmark.main=com.zcj.search.benchmark.SearchSelectivity \
 *     -Dbenchmark.args="docs/benchmarks/search/scaling/selectivity.csv"
 * </pre>
 */
public final class SearchSelectivity {

    private SearchSelectivity() {
    }

    public static void main(String[] args) throws Exception {
        Path out = Path.of(args.length > 0 ? args[0] : "selectivity.csv");
        List<String> rows = new ArrayList<>();
        rows.add("books,query,terms,matching_books,postings_read,positions_counted,postings_per_matching_book,"
                + "datamart_postings,datamart_mb");
        for (int books : new int[]{50, 100, 200, 400}) {
            Path db = SearchJmhBenchmark.datamart(books);
            try (Connection conn = DriverManager.getConnection("jdbc:sqlite:" + db)) {
                long datamartPostings = scalar(conn, "SELECT COUNT(*) FROM postings", List.of());
                for (String query : new String[]{"darcy", "the", "it was the best of times"}) {
                    List<String> terms = new ArrayList<>(new LinkedHashSet<>(Tokenizer.tokenize(query)));
                    String in = String.join(",", java.util.Collections.nCopies(terms.size(), "?"));
                    long matching = scalar(conn, "SELECT COUNT(*) FROM ("
                            + SearchScalingBenchmark.matchesSql(SearchScalingBenchmark.POSITIONS, terms.size()) + ")", terms);
                    long postings = scalar(conn, "SELECT COUNT(*) FROM postings p WHERE p.term IN (" + in + ")", terms);
                    long positions = scalar(conn, "SELECT COALESCE(SUM(" + SearchScalingBenchmark.POSITIONS
                            + "), 0) FROM postings p WHERE p.term IN (" + in + ")", terms);
                    rows.add(String.join(",", Integer.toString(books), "\"" + query + "\"",
                            Integer.toString(terms.size()), Long.toString(matching), Long.toString(postings),
                            Long.toString(positions),
                            String.format(Locale.ROOT, "%.2f", matching == 0 ? 0 : postings / (double) matching),
                            Long.toString(datamartPostings),
                            String.format(Locale.ROOT, "%.1f", Files.size(db) / 1048576.0)));
                }
            }
        }
        Files.createDirectories(out.toAbsolutePath().getParent());
        Files.write(out, rows);
        rows.forEach(System.out::println);
    }

    private static long scalar(Connection conn, String sql, List<String> terms) throws Exception {
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            SearchScalingBenchmark.bind(ps, terms);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? rs.getLong(1) : 0;
            }
        }
    }
}
