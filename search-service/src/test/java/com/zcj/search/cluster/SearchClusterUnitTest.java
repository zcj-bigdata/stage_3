package com.zcj.search.cluster;

import com.zcj.search.SearchRepository.BookResult;
import com.zcj.search.SearchRepository.Page;
import org.junit.jupiter.api.Test;

import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;

/** Merging of shard pages (design A) and the Consul registration, without a cluster. */
class SearchClusterUnitTest {

    private static BookResult r(int bookId, long hits) {
        return new BookResult(bookId, "t" + bookId, "a", "en", 2000, hits);
    }

    @Test
    void pagesOfDisjointShardsAreMergedLikeOneIndex() {
        // Each shard returned its first offset+limit = 4 matches; totals are per shard
        Page shard0 = new Page(5, List.of(r(4, 90), r(8, 50), r(12, 50), r(16, 10)));
        Page shard1 = new Page(2, List.of(r(1, 70), r(5, 50)));
        Page shard2 = new Page(0, List.of());

        Page first = ShardReplica.merge(List.of(shard0, shard1, shard2), 0, 2);
        assertEquals(7, first.total(), "total = sum of the shards");
        assertEquals(List.of(4, 1), first.results().stream().map(BookResult::bookId).toList());

        // Ties on hits are ordered by book_id, across shards
        Page second = ShardReplica.merge(List.of(shard0, shard1, shard2), 2, 2);
        assertEquals(List.of(5, 8), second.results().stream().map(BookResult::bookId).toList());

        Page beyond = ShardReplica.merge(List.of(shard0, shard1, shard2), 10, 2);
        assertEquals(7, beyond.total());
        assertEquals(List.of(), beyond.results());
    }

    @Test
    void registrationPointsTheReadinessCheckAtTheAdvertisedUrl() {
        SearchClusterSettings s = new SearchClusterSettings("A", "search-lab11", 7003, "http://10.0.0.11:7003", 200,
                "zcj", List.of("10.0.0.11"), 5701, "", 4, Path.of("data"), Path.of("ev"), Duration.ofSeconds(30),
                Duration.ofSeconds(2), Duration.ofSeconds(60), Duration.ofSeconds(10),
                "http://10.0.0.10:8500", "zcj-search", "1s");
        Map<String, Object> body = ConsulRegistration.registration(s);
        assertEquals("search-lab11", body.get("ID"));
        assertEquals("zcj-search", body.get("Name"));
        assertEquals("10.0.0.11", body.get("Address"));
        assertEquals(7003, body.get("Port"));
        @SuppressWarnings("unchecked")
        Map<String, Object> check = (Map<String, Object>) body.get("Check");
        assertEquals("http://10.0.0.11:7003/ready", check.get("HTTP"));
        assertEquals("1s", check.get("Interval"));
    }
}
