package com.zcj.common.memindex;

import com.hazelcast.cluster.Member;
import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.core.IExecutorService;
import com.hazelcast.map.IMap;
import com.hazelcast.query.Predicates;
import com.zcj.common.GutenbergBook;
import com.zcj.common.Tokenizer;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.StringJoiner;
import java.util.TreeMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Design B: a shared logical inverted index in the RAM of the Hazelcast members.
 *
 * <pre>
 *   index-b-postings  PostingKey(term, book, generation) -> "pos,pos,..."   partitioned by term
 *   index-b-books     bookId -> MemoryBook (metadata + published generation)  partitioned by book
 * </pre>
 *
 * Every map keeps one synchronous backup on another member. Writes (indexers) and reads
 * (search) use the same class, so both sides agree on the format.
 *
 * <b>Publication rule.</b> Indexing a book writes all its postings with generation
 * {@code g+1} and then replaces its {@link MemoryBook} entry with generation {@code g+1}.
 * That single {@code put} is the publication: a search counts, for each book, only the
 * postings of the generation in its entry, so it sees the previous version or the new one,
 * never a mix. The postings of older generations are deleted afterwards.
 *
 * <b>Query execution.</b> Each term is looked up on the member that owns its partition
 * ({@link TermLookupTask} via {@code submitToKeyOwner}); only occurrence counts travel. The
 * caller intersects the terms (AND), reads the book entries, applies the filters, ranks
 * (hits desc, book_id asc) and paginates: the same semantics as the Stage 2 search.
 */
public class MemoryIndex {

    public static final String POSTINGS_MAP = "index-b-postings";
    public static final String BOOKS_MAP = "index-b-books";
    public static final String EXECUTOR = "index-b-executor";
    static final int PUT_CHUNK = 2000;

    private final HazelcastInstance hz;
    private final IMap<PostingKey, String> postings;
    private final IMap<Integer, MemoryBook> books;

    public MemoryIndex(HazelcastInstance hz) {
        this.hz = hz;
        this.postings = hz.getMap(POSTINGS_MAP);
        this.books = hz.getMap(BOOKS_MAP);
    }

    // ------------------------------------------------------------------ writing

    public record IndexedBook(int bookId, long generation, int terms, int tokens, long committedAt, long publishedAt) {
    }

    /**
     * Indexes (or re-indexes) one book and publishes it. Idempotent: repeating it after a
     * crash rewrites the same generation and publishes it. Must be called by the single
     * writer of the book (the owner of its shard), so generations of one book never race.
     */
    public IndexedBook write(int bookId, String header, String body, String taskId, String worker) {
        GutenbergBook.Metadata meta = GutenbergBook.parseHeader(header);
        List<String> tokens = Tokenizer.tokenize(body);
        Map<String, StringJoiner> positions = new LinkedHashMap<>();
        for (int i = 0; i < tokens.size(); i++) {
            positions.computeIfAbsent(tokens.get(i), t -> new StringJoiner(",")).add(Integer.toString(i));
        }

        MemoryBook current = books.get(bookId);
        long generation = (current == null ? 0 : current.generation()) + 1;

        Map<PostingKey, String> chunk = new HashMap<>();
        for (Map.Entry<String, StringJoiner> e : positions.entrySet()) {
            chunk.put(new PostingKey(e.getKey(), bookId, generation), e.getValue().toString());
            if (chunk.size() >= PUT_CHUNK) {
                postings.putAll(chunk);
                chunk.clear();
            }
        }
        if (!chunk.isEmpty()) {
            postings.putAll(chunk);
        }
        long committedAt = System.currentTimeMillis();

        // Publication: one put switches the book to the new generation
        MemoryBook published = new MemoryBook(bookId, meta.title(), meta.author(), meta.language(), meta.year(),
                generation, positions.size(), taskId, worker, committedAt, System.currentTimeMillis());
        books.put(bookId, published);

        // Older generations (and leftovers of interrupted attempts) are no longer visible
        postings.removeAll(Predicates.and(
                Predicates.equal("__key.bookId", bookId),
                Predicates.lessThan("__key.generation", generation)));
        return new IndexedBook(bookId, generation, positions.size(), tokens.size(), committedAt,
                published.publishedAt());
    }

    // ------------------------------------------------------------------ querying

    public record Result(int bookId, String title, String author, String language, Integer year, long hits) {
    }

    /** Where each term was looked up: the evidence of distributed execution. */
    public record Lookup(String term, String member, int partition, int postings, long micros) {
    }

    public record SearchResult(List<String> terms, long total, List<Result> results, List<Lookup> lookups) {
    }

    public record Page(long total, List<Result> results) {
    }

    public SearchResult search(String query, String author, String language, Integer year,
                               int offset, int limit, Duration timeout) throws InterruptedException {
        List<String> terms = new ArrayList<>(new LinkedHashSet<>(Tokenizer.tokenize(query)));
        if (terms.isEmpty()) {
            throw new IllegalArgumentException("q must contain at least one word (letters a-z)");
        }
        IExecutorService executor = hz.getExecutorService(EXECUTOR);
        Map<String, Future<TermHits>> futures = new LinkedHashMap<>();
        for (String term : terms) {
            futures.put(term, executor.submitToKeyOwner(new TermLookupTask(term), term));
        }
        long deadline = System.nanoTime() + timeout.toNanos();
        List<TermHits> perTerm = new ArrayList<>();
        List<Lookup> lookups = new ArrayList<>();
        for (Map.Entry<String, Future<TermHits>> f : futures.entrySet()) {
            TermHits hits;
            try {
                hits = f.getValue().get(Math.max(0, deadline - System.nanoTime()), TimeUnit.NANOSECONDS);
            } catch (ExecutionException e) {
                throw new IllegalStateException("lookup of '" + f.getKey() + "' failed: " + e.getCause(), e.getCause());
            } catch (TimeoutException e) {
                f.getValue().cancel(true);
                throw new IllegalStateException("lookup of '" + f.getKey() + "' timed out");
            }
            perTerm.add(hits);
            lookups.add(new Lookup(hits.term(), hits.member(), hits.partition(), hits.hits().size(), hits.micros()));
        }

        Set<Integer> candidates = candidates(perTerm);
        Map<Integer, MemoryBook> entries = candidates.isEmpty() ? Map.of() : books.getAll(candidates);
        List<Result> matches = combine(perTerm, entries);
        Page page = rank(matches, author, language, year, offset, limit);
        return new SearchResult(terms, page.total(), page.results(), lookups);
    }

    /** Books that have a posting (of any generation) for every term. */
    static Set<Integer> candidates(List<TermHits> perTerm) {
        Set<Integer> result = null;
        for (TermHits t : perTerm) {
            Set<Integer> books = new HashSet<>();
            for (TermHits.Hit h : t.hits()) {
                books.add(h.bookId());
            }
            if (result == null) {
                result = books;
            } else {
                result.retainAll(books);
            }
        }
        return result == null ? new HashSet<>() : result;
    }

    /**
     * Keeps the published books that contain every term in their published generation and
     * sums their occurrences. Postings of other generations are ignored.
     */
    static List<Result> combine(List<TermHits> perTerm, Map<Integer, MemoryBook> entries) {
        List<Result> results = new ArrayList<>();
        for (MemoryBook book : entries.values()) {
            long total = 0;
            boolean all = true;
            for (TermHits t : perTerm) {
                int occ = 0;
                for (TermHits.Hit h : t.hits()) {
                    if (h.bookId() == book.bookId() && h.generation() == book.generation()) {
                        occ = h.occurrences();
                        break;
                    }
                }
                if (occ == 0) {
                    all = false;
                    break;
                }
                total += occ;
            }
            if (all) {
                results.add(new Result(book.bookId(), book.title(), book.author(), book.language(), book.year(), total));
            }
        }
        return results;
    }

    /** Filters (author substring, exact language and year), ranking and pagination as in Stage 2. */
    public static Page rank(List<Result> matches, String author, String language, Integer year, int offset, int limit) {
        String authorLower = author == null || author.isBlank() ? null : author.toLowerCase(Locale.ROOT);
        List<Result> kept = matches.stream()
                .filter(r -> authorLower == null
                        || (r.author() != null && r.author().toLowerCase(Locale.ROOT).contains(authorLower)))
                .filter(r -> language == null || language.isBlank() || language.equalsIgnoreCase(r.language()))
                .filter(r -> year == null || year.equals(r.year()))
                .sorted(Comparator.comparingLong(Result::hits).reversed().thenComparingInt(Result::bookId))
                .toList();
        int from = Math.min(Math.max(0, offset), kept.size());
        int to = Math.min(kept.size(), from + Math.max(0, limit));
        return new Page(kept.size(), kept.subList(from, to));
    }

    // ------------------------------------------------------------------ placement

    public record Placement(boolean clusterSafe, int partitions, Map<String, Integer> partitionsByMember,
                            List<PlacementTask.MemberPlacement> members) {
    }

    /** Which member owns how many partitions, and the primary/backup entries each one holds. */
    public Placement placement(Duration timeout) throws Exception {
        Map<String, Integer> byMember = new TreeMap<>();
        int partitions = 0;
        for (var p : hz.getPartitionService().getPartitions()) {
            partitions++;
            Member owner = p.getOwner();
            byMember.merge(owner == null ? "unassigned" : memberName(owner), 1, Integer::sum);
        }
        List<PlacementTask.MemberPlacement> members = new ArrayList<>();
        for (Future<PlacementTask.MemberPlacement> f :
                hz.getExecutorService(EXECUTOR).submitToAllMembers(new PlacementTask()).values()) {
            members.add(f.get(timeout.toMillis(), TimeUnit.MILLISECONDS));
        }
        members.sort(Comparator.comparing(PlacementTask.MemberPlacement::member));
        return new Placement(hz.getPartitionService().isClusterSafe(), partitions, byMember, members);
    }

    /** Partition of a term and the member that owns it (to show where a lookup goes). */
    public Lookup locate(String term) {
        var partition = hz.getPartitionService().getPartition(term);
        return new Lookup(term, partition.getOwner() == null ? "unassigned" : memberName(partition.getOwner()),
                partition.getPartitionId(), -1, -1);
    }

    // ------------------------------------------------------------------ helpers

    static int occurrences(String positions) {
        if (positions == null || positions.isEmpty()) {
            return 0;
        }
        int n = 1;
        for (int i = 0; i < positions.length(); i++) {
            if (positions.charAt(i) == ',') {
                n++;
            }
        }
        return n;
    }

    /** Worker id of a member (attribute "worker"), or its address. */
    public static String memberName(Member member) {
        String worker = member.getAttribute("worker");
        return worker != null ? worker : member.getAddress().toString();
    }
}
