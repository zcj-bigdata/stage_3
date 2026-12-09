package com.zcj.search.cluster;

import com.hazelcast.cluster.Member;
import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.map.IMap;
import com.hazelcast.partition.Partition;
import com.zcj.common.memindex.MemoryBook;
import com.zcj.common.memindex.MemoryIndex;
import com.zcj.search.SearchBackend;
import com.zcj.search.SearchQuery;
import com.zcj.search.SearchRepository;

import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.StringJoiner;
import java.util.TreeMap;

/**
 * Design B: the replica holds no index. It is a Hazelcast <b>lite member</b> (no partitions)
 * and answers every query with {@link MemoryIndex}: each term is looked up on the member
 * that owns its partition and only the occurrence counts come back; the replica intersects
 * the terms, filters, ranks and paginates (the Stage 2 semantics).
 *
 * <b>Readiness.</b> The replica is ready when it is a running member of the cluster, the
 * cluster has at least one data member and every partition has an owner: then every term
 * can be looked up. {@code cluster_safe} (all backups in sync) is reported but not required,
 * because queries keep working while backups are being re-created after a failure.
 *
 * <b>Visibility.</b> A book is visible as soon as the indexer publishes it (one {@code put}
 * of its entry in {@code index-b-books}): there is nothing to download.
 */
public class MemoryBackend implements SearchBackend {

    private final HazelcastInstance hz;
    private final MemoryIndex index;
    private final IMap<Integer, MemoryBook> books;
    private final Duration timeout;

    public MemoryBackend(HazelcastInstance hz, Duration timeout) {
        this.hz = hz;
        this.index = new MemoryIndex(hz);
        this.books = hz.getMap(MemoryIndex.BOOKS_MAP);
        this.timeout = timeout;
    }

    @Override
    public Outcome search(SearchQuery query) throws Exception {
        MemoryIndex.SearchResult r = index.search(query.q(), query.author(), query.language(), query.year(),
                query.offset(), query.limit(), timeout);
        List<SearchRepository.BookResult> results = r.results().stream()
                .map(b -> new SearchRepository.BookResult(b.bookId(), b.title(), b.author(), b.language(),
                        b.year(), b.hits()))
                .toList();
        // Evidence: the member that executed the lookup of every term
        StringJoiner state = new StringJoiner(";", "B:", "");
        for (MemoryIndex.Lookup l : r.lookups()) {
            state.add(l.term() + "@" + l.member() + "/p" + l.partition());
        }
        return new Outcome(new SearchRepository.Page(r.total(), results), state.toString());
    }

    @Override
    public SearchRepository.Book findBook(int bookId) {
        MemoryBook b = books.get(bookId);
        return b == null ? null : new SearchRepository.Book(b.bookId(), b.title(), b.author(), b.language(), b.year());
    }

    @Override
    public Map<String, Object> filterValues() {
        Map<String, Long> languages = new TreeMap<>();
        Map<Integer, Long> years = new TreeMap<>();
        Map<String, Long> authors = new TreeMap<>();
        for (MemoryBook b : books.values()) {
            if (b.language() != null) {
                languages.merge(b.language(), 1L, Long::sum);
            }
            if (b.year() != null) {
                years.merge(b.year(), 1L, Long::sum);
            }
            if (b.author() != null) {
                authors.merge(b.author(), 1L, Long::sum);
            }
        }
        Map<String, Object> filters = new LinkedHashMap<>();
        filters.put("languages", counts(languages));
        filters.put("years", counts(years));
        filters.put("authors", counts(authors));
        return filters;
    }

    @Override
    public Readiness readiness() {
        Map<String, Object> details = new LinkedHashMap<>();
        try {
            if (!hz.getLifecycleService().isRunning()) {
                return new Readiness(false, "not a member of the cluster", details);
            }
            List<String> dataMembers = new ArrayList<>();
            for (Member m : hz.getCluster().getMembers()) {
                if (!m.isLiteMember()) {
                    dataMembers.add(MemoryIndex.memberName(m));
                }
            }
            int unowned = 0;
            int partitions = 0;
            for (Partition p : hz.getPartitionService().getPartitions()) {
                partitions++;
                if (p.getOwner() == null) {
                    unowned++;
                }
            }
            details.put("data_members", dataMembers);
            details.put("partitions", partitions);
            details.put("unowned_partitions", unowned);
            details.put("cluster_safe", hz.getPartitionService().isClusterSafe());
            if (dataMembers.isEmpty()) {
                return new Readiness(false, "no data member holds the index", details);
            }
            if (unowned > 0) {
                return new Readiness(false, unowned + " partitions have no owner", details);
            }
            return new Readiness(true, "every partition of the index has an owner", details);
        } catch (RuntimeException e) {
            return new Readiness(false, "cluster not reachable: " + e.getMessage(), details);
        }
    }

    @Override
    public String design() {
        return "B";
    }

    /** Values in their natural order (the TreeMap order), as {@code GET /search/filters} in Stage 2. */
    private static <K> List<Map<String, Object>> counts(Map<K, Long> values) {
        List<Map<String, Object>> list = new ArrayList<>();
        for (Map.Entry<K, Long> e : values.entrySet()) {
            Map<String, Object> entry = new LinkedHashMap<>();
            entry.put("value", e.getKey());
            entry.put("books", e.getValue());
            list.add(entry);
        }
        return list;
    }
}
