package com.zcj.search.cluster;

import com.hazelcast.core.EntryEvent;
import com.hazelcast.core.HazelcastInstance;
import com.hazelcast.map.IMap;
import com.hazelcast.map.listener.EntryAddedListener;
import com.hazelcast.map.listener.EntryUpdatedListener;
import com.hazelcast.multimap.MultiMap;
import com.zcj.common.cluster.ShardVersion;
import com.zcj.common.cluster.Shards;
import com.zcj.common.cluster.SnapshotFiles;
import com.zcj.search.SearchBackend;
import com.zcj.search.SearchEvidence;
import com.zcj.search.SearchQuery;
import com.zcj.search.SearchRepository;

import java.io.IOException;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.StringJoiner;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Design A: the replica keeps its own complete copy of the index, one SQLite file per shard,
 * and answers every query locally.
 *
 * <b>Loading.</b> The replica follows {@code index-manifest} (an entry listener, plus a poll
 * every {@code MANIFEST_POLL_SECONDS} in case an event is lost). When the manifest points to
 * a version of a shard newer than the loaded one, it downloads that snapshot from the
 * publishing indexer or from any other holder in {@code index-snapshot-holders}, checks its
 * sha256 and its number of books, and switches to it in one step: a query uses either the
 * old version of a shard or the new one, never a partial file. The replica then registers
 * itself as a holder of that version and serves it to other nodes
 * ({@code GET /index/snapshots/{shard}/{version}}), so a new replica or a new shard owner
 * can copy it without the original indexer.
 *
 * <b>Readiness.</b> The replica is ready when:
 * <ol>
 *   <li>it has read the manifest in the last {@code SEARCH_MAX_STALENESS_SECONDS} (otherwise
 *       it cannot know whether its copies are current, e.g. it lost the cluster), and</li>
 *   <li>it has a loaded copy of every shard in the manifest, and no shard has been behind a
 *       newer published version for longer than {@code SEARCH_MAX_STALENESS_SECONDS}.</li>
 * </ol>
 * The contract of the indexers asks for "a version ≥ the manifest's". Applied literally,
 * every publication would make every replica unready until it downloads the new version,
 * so all replicas would leave the routing pool at the same time. The staleness bound keeps
 * a replica in the pool while it catches up with a normal publication and takes it out if
 * it falls behind (failed downloads, lost cluster). The delay between a publication and the
 * moment each replica serves it is recorded as evidence (freshness).
 *
 * <b>Query.</b> Books are disjoint between shards, so a query runs on every shard and the
 * pages are merged: the totals are added, and each shard returns its first
 * {@code offset + limit} matches, which contain every candidate of the requested page.
 */
public class ShardReplica implements SearchBackend {

    /** One loaded shard copy. */
    record LoadedShard(ShardVersion version, Path file, SearchRepository repository, long loadedAt) {
    }

    private final HazelcastInstance hz;
    private final SearchClusterSettings settings;
    private final SearchEvidence evidence;
    private final IMap<Integer, ShardVersion> manifest;
    private final MultiMap<String, String> holders;
    private final ScheduledExecutorService sync;
    private final AtomicBoolean syncPending = new AtomicBoolean(false);

    private volatile Map<Integer, LoadedShard> loaded = Map.of();
    private volatile Map<Integer, ShardVersion> lastManifest = Map.of();
    private volatile long lastManifestReadAt = 0;
    private volatile String lastError = null;
    /** "shard:version" -> local time when this replica first saw that version in the manifest. */
    private final Map<String, Long> firstSeen = new ConcurrentHashMap<>();
    /** Files of previous versions, deleted one load later (a query may still be reading them). */
    private final Map<Integer, Path> retired = new ConcurrentHashMap<>();
    private UUID listenerId;

    public ShardReplica(HazelcastInstance hz, SearchClusterSettings settings, SearchEvidence evidence) {
        this.hz = hz;
        this.settings = settings;
        this.evidence = evidence;
        this.manifest = hz.getMap(Shards.MANIFEST_MAP);
        this.holders = hz.getMultiMap(Shards.SNAPSHOT_HOLDERS_MAP);
        this.sync = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "shard-sync-" + settings.workerId());
            t.setDaemon(true);
            return t;
        });
    }

    /** Starts following the manifest. The local folder is emptied: every run starts from no copy. */
    public ShardReplica start() throws IOException {
        Files.createDirectories(settings.dataDir());
        try (DirectoryStream<Path> old = Files.newDirectoryStream(settings.dataDir())) {
            for (Path p : old) {
                Files.deleteIfExists(p);
            }
        }
        listenerId = manifest.addEntryListener(new ManifestListener(), false);
        sync.scheduleWithFixedDelay(this::requestSync, 0, settings.manifestPoll().toMillis(), TimeUnit.MILLISECONDS);
        return this;
    }

    private final class ManifestListener implements EntryAddedListener<Integer, ShardVersion>,
            EntryUpdatedListener<Integer, ShardVersion> {
        @Override
        public void entryAdded(EntryEvent<Integer, ShardVersion> event) {
            requestSync();
        }

        @Override
        public void entryUpdated(EntryEvent<Integer, ShardVersion> event) {
            requestSync();
        }
    }

    /** Schedules a synchronization; several requests while one is pending become one. */
    private void requestSync() {
        if (syncPending.compareAndSet(false, true)) {
            sync.execute(() -> {
                syncPending.set(false);
                syncOnce();
            });
        }
    }

    /** Reads the manifest and loads every shard version newer than the local copy. */
    void syncOnce() {
        Map<Integer, ShardVersion> current;
        try {
            current = new HashMap<>(manifest);
        } catch (RuntimeException e) {
            lastError = "manifest not readable: " + e.getMessage();
            return;
        }
        long now = System.currentTimeMillis();
        lastManifest = Map.copyOf(current);
        lastManifestReadAt = now;
        for (ShardVersion v : current.values()) {
            firstSeen.putIfAbsent(Shards.holderKey(v.shard(), v.version()), now);
            LoadedShard local = loaded.get(v.shard());
            if (local == null || v.supersedes(local.version())) {
                try {
                    load(v);
                    lastError = null;
                } catch (Exception e) {
                    lastError = "shard " + v.shard() + " v" + v.version() + ": " + e.getMessage();
                    event("load_failed", lastError);
                }
            }
        }
    }

    private void load(ShardVersion v) throws Exception {
        String key = Shards.holderKey(v.shard(), v.version());
        Path target = settings.dataDir().resolve("shard-" + v.shard() + "-v" + v.version() + "-e" + v.epoch() + ".db");

        // Sources: the publishing indexer first, then every other node that holds this version
        List<String> sources = new ArrayList<>();
        if (v.url() != null && !v.url().isBlank()) {
            sources.add(v.url());
        }
        for (String holder : holders.get(key)) {
            String url = holder + "/index/snapshots/" + v.shard() + "/" + v.version();
            if (!holder.equals(settings.advertisedUrl()) && !sources.contains(url)) {
                sources.add(url);
            }
        }
        long started = System.currentTimeMillis();
        String from = null;
        Exception lastFailure = null;
        for (String url : sources) {
            try {
                SnapshotFiles.download(url, v.sha256(), target, settings.snapshotTimeout());
                from = url;
                break;
            } catch (Exception e) {
                lastFailure = e;
                event("download_failed", key + " from " + url + ": " + e.getMessage());
            }
        }
        if (from == null) {
            throw new IOException("no holder could serve " + key + (lastFailure == null ? ""
                    : " (last error: " + lastFailure.getMessage() + ")"));
        }
        long books = countBooks(target);
        if (books != v.books()) {
            Files.deleteIfExists(target);
            throw new IOException("snapshot " + key + " has " + books + " books, the manifest says " + v.books());
        }

        // Switch in one step: queries that already started keep their copy of the map
        long loadedAt = System.currentTimeMillis();
        Map<Integer, LoadedShard> next = new HashMap<>(loaded);
        LoadedShard previous = next.put(v.shard(), new LoadedShard(v, target,
                SearchRepository.immutableSnapshot(target), loadedAt));
        loaded = Map.copyOf(next);

        holders.put(key, settings.advertisedUrl());
        if (previous != null) {
            holders.remove(Shards.holderKey(previous.version().shard(), previous.version().version()),
                    settings.advertisedUrl());
            Path older = retired.put(v.shard(), previous.file());
            deleteQuietly(older);
        }
        long seen = firstSeen.getOrDefault(key, loadedAt);
        event("loaded", "shard=" + v.shard() + " version=" + v.version() + " epoch=" + v.epoch()
                + " books=" + v.books() + " bytes=" + Files.size(target) + " from=" + from
                + " download_ms=" + (loadedAt - started) + " behind_ms=" + (loadedAt - seen)
                + " since_publication_ms=" + (loadedAt - v.publishedAt()));
    }

    // ------------------------------------------------------------------ SearchBackend

    @Override
    public Outcome search(SearchQuery query) throws Exception {
        Map<Integer, LoadedShard> shards = loaded;  // one consistent set of versions per query
        int window = query.offset() + query.limit();
        SearchQuery perShard = new SearchQuery(query.q(), query.terms(), query.author(), query.language(),
                query.year(), 0, window);
        List<SearchRepository.Page> pages = new ArrayList<>();
        for (LoadedShard shard : new TreeMap<>(shards).values()) {
            pages.add(shard.repository().search(perShard));
        }
        return new Outcome(merge(pages, query.offset(), query.limit()), state(shards));
    }

    /**
     * Merges the pages of disjoint shards: totals are added, results are ordered as in
     * Stage 2 (hits descending, then book_id) and the requested page is cut.
     */
    static SearchRepository.Page merge(List<SearchRepository.Page> pages, int offset, int limit) {
        long total = 0;
        List<SearchRepository.BookResult> all = new ArrayList<>();
        for (SearchRepository.Page p : pages) {
            total += p.total();
            all.addAll(p.results());
        }
        all.sort(Comparator.comparingLong(SearchRepository.BookResult::hits).reversed()
                .thenComparingInt(SearchRepository.BookResult::bookId));
        int from = Math.min(offset, all.size());
        int to = Math.min(all.size(), from + limit);
        return new SearchRepository.Page(total, List.copyOf(all.subList(from, to)));
    }

    @Override
    public SearchRepository.Book findBook(int bookId) throws Exception {
        Map<Integer, LoadedShard> shards = loaded;
        LoadedShard owner = shards.get(Shards.shardOf(bookId, settings.shardCount()));
        if (owner != null) {
            return owner.repository().findBook(bookId);
        }
        for (LoadedShard shard : shards.values()) {
            SearchRepository.Book book = shard.repository().findBook(bookId);
            if (book != null) {
                return book;
            }
        }
        return null;
    }

    @Override
    @SuppressWarnings("unchecked")
    public Map<String, Object> filterValues() throws Exception {
        Map<String, Map<Object, Long>> merged = new LinkedHashMap<>();
        for (String key : List.of("languages", "years", "authors")) {
            merged.put(key, new TreeMap<>(ShardReplica::compareValues));
        }
        for (LoadedShard shard : loaded.values()) {
            Map<String, Object> values = shard.repository().filterValues();
            for (String key : merged.keySet()) {
                for (Map<String, Object> entry : (List<Map<String, Object>>) values.get(key)) {
                    merged.get(key).merge(entry.get("value"), ((Number) entry.get("books")).longValue(), Long::sum);
                }
            }
        }
        Map<String, Object> result = new LinkedHashMap<>();
        merged.forEach((key, counts) -> {
            List<Map<String, Object>> list = new ArrayList<>();
            counts.forEach((value, books) -> {
                Map<String, Object> entry = new LinkedHashMap<>();
                entry.put("value", value);
                entry.put("books", books);
                list.add(entry);
            });
            result.put(key, list);
        });
        return result;
    }

    @Override
    public Readiness readiness() {
        long now = System.currentTimeMillis();
        long staleness = settings.maxStaleness().toMillis();
        Map<Integer, LoadedShard> shards = loaded;
        Map<Integer, ShardVersion> published = lastManifest;

        Map<String, Object> details = new LinkedHashMap<>();
        Map<String, Object> perShard = new TreeMap<>();
        for (ShardVersion v : published.values()) {
            LoadedShard local = shards.get(v.shard());
            Map<String, Object> s = new LinkedHashMap<>();
            s.put("published", v.version());
            s.put("loaded", local == null ? null : local.version().version());
            perShard.put(Integer.toString(v.shard()), s);
        }
        details.put("shards", perShard);
        details.put("manifest_read_ms_ago", lastManifestReadAt == 0 ? null : now - lastManifestReadAt);
        details.put("last_error", lastError);

        if (lastManifestReadAt == 0) {
            return new Readiness(false, "manifest not read yet", details);
        }
        if (now - lastManifestReadAt > staleness) {
            return new Readiness(false, "manifest not read for " + (now - lastManifestReadAt) / 1000
                    + " s: cannot tell whether the local copies are current", details);
        }
        if (published.isEmpty()) {
            return new Readiness(true, "no shard published yet (empty index)", details);
        }
        for (ShardVersion v : published.values()) {
            LoadedShard local = shards.get(v.shard());
            if (local == null) {
                return new Readiness(false, "shard " + v.shard() + " not loaded yet", details);
            }
            if (!Files.isRegularFile(local.file())) {
                return new Readiness(false, "local copy of shard " + v.shard() + " is missing", details);
            }
            if (v.supersedes(local.version())) {
                long behind = now - firstSeen.getOrDefault(Shards.holderKey(v.shard(), v.version()), now);
                if (behind > staleness) {
                    return new Readiness(false, "shard " + v.shard() + " behind version " + v.version()
                            + " for " + behind / 1000 + " s", details);
                }
            }
        }
        return new Readiness(true, "every published shard loaded", details);
    }

    @Override
    public String design() {
        return "A";
    }

    /** Local file of a loaded shard version, served to other nodes; null if not held here. */
    public Path snapshotFile(int shard, long version) {
        LoadedShard local = loaded.get(shard);
        if (local != null && local.version().version() == version && Files.isRegularFile(local.file())) {
            return local.file();
        }
        return null;
    }

    /** Loaded version of every shard (status endpoint). */
    public Map<Integer, ShardVersion> loadedVersions() {
        Map<Integer, ShardVersion> versions = new TreeMap<>();
        loaded.forEach((shard, l) -> versions.put(shard, l.version()));
        return versions;
    }

    @Override
    public void close() {
        sync.shutdownNow();
        try {
            if (listenerId != null) {
                manifest.removeEntryListener(listenerId);
            }
            for (LoadedShard l : loaded.values()) {
                holders.remove(Shards.holderKey(l.version().shard(), l.version().version()), settings.advertisedUrl());
            }
        } catch (RuntimeException ignored) {
            // the cluster may already be gone
        }
    }

    // ------------------------------------------------------------------ helpers

    private static String state(Map<Integer, LoadedShard> shards) {
        StringJoiner joiner = new StringJoiner(";", "A:", "");
        new TreeMap<>(shards).forEach((shard, l) ->
                joiner.add(shard + "=v" + l.version().version() + "e" + l.version().epoch()));
        return joiner.toString();
    }

    private static long countBooks(Path file) throws SQLException {
        try (Connection conn = DriverManager.getConnection(SearchRepository.immutableUrl(file));
             Statement st = conn.createStatement();
             ResultSet rs = st.executeQuery("SELECT COUNT(*) FROM books")) {
            return rs.next() ? rs.getLong(1) : 0;
        }
    }

    private static int compareValues(Object a, Object b) {
        if (a instanceof Number x && b instanceof Number y) {
            return Long.compare(x.longValue(), y.longValue());
        }
        return String.valueOf(a).compareTo(String.valueOf(b));
    }

    private void event(String name, String detail) {
        if (evidence != null) {
            evidence.event(name, detail);
        }
    }

    private static void deleteQuietly(Path file) {
        if (file == null) {
            return;
        }
        try {
            Files.deleteIfExists(file);
            Files.deleteIfExists(file.resolveSibling(file.getFileName() + "-wal"));
            Files.deleteIfExists(file.resolveSibling(file.getFileName() + "-shm"));
        } catch (IOException ignored) {
            // still open by a query (Windows): it is removed with the folder at the next start
        }
    }
}
