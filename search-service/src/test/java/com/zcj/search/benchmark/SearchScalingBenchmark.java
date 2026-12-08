package com.zcj.search.benchmark;

import com.zcj.common.Tokenizer;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Warmup;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.concurrent.TimeUnit;

/**
 * Stage 2 feedback, improvement 2: how the cost of frequent and rare queries grows as the
 * index grows, and whether more threads or less work per query helps more.
 *
 * <ul>
 *   <li>{@code books}: size of the datamart (50 to 400 books, copies of the five samples);</li>
 *   <li>{@code query}: a rare word, a frequent word and a six-word sentence;</li>
 *   <li>{@code counting}: {@code positions} = the Stage 2 search (occurrences counted from the
 *       positions string of every posting), {@code frequency} = the same query reading a
 *       precomputed {@code frequency} column (less work per posting, same result).</li>
 * </ul>
 * Run with {@code -t 1} and {@code -t 4} to compare the effect of threads. The selectivity of
 * each query at each size (matching books, postings read, positions counted) is written by
 * {@link SearchSelectivity}.
 *
 * <pre>
 *   ./mvnw -q -pl search-service -am test-compile exec:exec -Dbenchmark.main=org.openjdk.jmh.Main \
 *     -Dbenchmark.args="SearchScalingBenchmark -t 1 -rf csv -rff docs/benchmarks/search/scaling/search_scaling_t1.csv"
 * </pre>
 */
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
@Warmup(iterations = 5, time = 1)
@Measurement(iterations = 10, time = 1)
@Fork(value = 2, jvmArgs = {"-Xms1g", "-Xmx1g"})
@State(Scope.Benchmark)
public class SearchScalingBenchmark {

    static final String POSITIONS = "(LENGTH(p.positions) - LENGTH(REPLACE(p.positions, ',', '')) + 1)";
    static final String FREQUENCY = "p.frequency";

    @Param({"50", "100", "200", "400"})
    public int books;

    @Param({"darcy", "the", "it was the best of times"})
    public String query;

    @Param({"positions", "frequency"})
    public String counting;

    private Path db;
    private List<String> terms;
    private String countSql;
    private String pageSql;

    /** One connection per benchmark thread, reused (as the Stage 2 search does). */
    @State(Scope.Thread)
    public static class ThreadConnection {
        Connection conn;

        @Setup(Level.Trial)
        public void open(SearchScalingBenchmark b) throws SQLException {
            conn = DriverManager.getConnection("jdbc:sqlite:" + b.db);
        }

        @TearDown(Level.Trial)
        public void close() throws SQLException {
            conn.close();
        }
    }

    @Setup(Level.Trial)
    public void setUp() throws Exception {
        db = counting.equals("frequency") ? withFrequency(books) : SearchJmhBenchmark.datamart(books);
        terms = new ArrayList<>(new LinkedHashSet<>(Tokenizer.tokenize(query)));
        String matches = matchesSql(counting.equals("frequency") ? FREQUENCY : POSITIONS, terms.size());
        countSql = "SELECT COUNT(*) FROM (" + matches + ")";
        pageSql = matches + " ORDER BY hits DESC, b.book_id ASC LIMIT 20";

        // Same answer with both ways of counting: the comparison is about cost only
        try (Connection a = DriverManager.getConnection("jdbc:sqlite:" + SearchJmhBenchmark.datamart(books));
             Connection f = DriverManager.getConnection("jdbc:sqlite:" + withFrequency(books))) {
            String positions = page(a, matchesSql(POSITIONS, terms.size()), terms);
            String frequency = page(f, matchesSql(FREQUENCY, terms.size()), terms);
            if (!positions.equals(frequency)) {
                throw new IllegalStateException("frequency column gives another answer for " + query);
            }
        }
    }

    @Benchmark
    public long search(ThreadConnection t) throws SQLException {
        long total;
        try (PreparedStatement ps = t.conn.prepareStatement(countSql)) {
            bind(ps, terms);
            try (ResultSet rs = ps.executeQuery()) {
                total = rs.next() ? rs.getLong(1) : 0;
            }
        }
        long sum = total;
        try (PreparedStatement ps = t.conn.prepareStatement(pageSql)) {
            bind(ps, terms);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    sum += rs.getLong("hits");
                }
            }
        }
        return sum;
    }

    // ------------------------------------------------------------------ helpers

    /** The query of SearchRepository (AND of the terms, hits per book), with a given counting expression. */
    static String matchesSql(String occurrences, int termCount) {
        return "SELECT b.book_id, SUM(" + occurrences + ") AS hits "
                + "FROM postings p JOIN books b ON b.book_id = p.book_id "
                + "WHERE p.term IN (" + String.join(",", Collections.nCopies(termCount, "?")) + ") "
                + "GROUP BY b.book_id HAVING COUNT(DISTINCT p.term) = " + termCount;
    }

    static String page(Connection conn, String matches, List<String> terms) throws SQLException {
        StringBuilder sb = new StringBuilder();
        try (PreparedStatement ps = conn.prepareStatement(matches + " ORDER BY hits DESC, b.book_id ASC")) {
            bind(ps, terms);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    sb.append(rs.getInt(1)).append(':').append(rs.getLong(2)).append(' ');
                }
            }
        }
        return sb.toString();
    }

    static void bind(PreparedStatement ps, List<String> terms) throws SQLException {
        for (int i = 0; i < terms.size(); i++) {
            ps.setString(i + 1, terms.get(i));
        }
    }

    /**
     * Copy of the datamart with a precomputed {@code frequency} column in {@code postings}
     * (occurrences of the term in the book). Built once per size, next to the original.
     */
    static Path withFrequency(int books) throws Exception {
        Path original = SearchJmhBenchmark.datamart(books);
        Path dir = original.getParent();
        Path copy = dir.resolve("search-frequency.db");
        Path complete = dir.resolve("complete-frequency");
        if (!Files.exists(complete)) {
            Files.copy(original, copy, StandardCopyOption.REPLACE_EXISTING);
            try (Connection conn = DriverManager.getConnection("jdbc:sqlite:" + copy);
                 Statement st = conn.createStatement()) {
                st.execute("ALTER TABLE postings ADD COLUMN frequency INTEGER");
                st.execute("UPDATE postings SET frequency = LENGTH(positions) - LENGTH(REPLACE(positions, ',', '')) + 1");
            }
            Files.createFile(complete);
        }
        return copy;
    }
}
