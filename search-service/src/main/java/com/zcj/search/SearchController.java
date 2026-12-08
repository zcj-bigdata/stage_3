package com.zcj.search;

import com.zcj.common.ApiError;
import com.zcj.common.Http;
import io.javalin.http.Context;
import io.javalin.http.HttpStatus;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * HTTP handlers of the front-end API. The responses are the Stage 2 contract; in the
 * cluster every response also carries, as headers, the evidence of who served it:
 *
 * <pre>
 *   X-Request-Id    id of the request (the gateway's, or a new one)
 *   X-Served-By     worker id of this replica
 *   X-Index-State   index state used: shard versions (design A) or term owners (design B)
 * </pre>
 *
 * A replica that is not ready answers {@code 503 not_ready} instead of serving an
 * incomplete or stale index.
 */
public class SearchController {

    private final SearchBackend backend;
    private final String worker;
    private final SearchEvidence evidence;

    public SearchController(SearchRepository repository) {
        this(new LocalBackend(repository), "local", null);
    }

    public SearchController(SearchBackend backend, String worker, SearchEvidence evidence) {
        this.backend = backend;
        this.worker = worker;
        this.evidence = evidence;
    }

    /** GET /search?q=&author=&language=&year=&offset=&limit= */
    public void search(Context ctx) throws Exception {
        long start = System.nanoTime();
        String requestId = identify(ctx);
        if (!servable(ctx)) {
            record(requestId, ctx, 503, -1, start, "not_ready");
            return;
        }
        SearchQuery query = SearchQuery.parse(ctx::queryParam);
        SearchBackend.Outcome outcome = backend.search(query);
        SearchRepository.Page page = outcome.page();

        List<Map<String, Object>> results = page.results().stream().map(r -> {
            Map<String, Object> item = book(r.bookId(), r.title(), r.author(), r.language(), r.year());
            item.put("hits", r.hits());
            return item;
        }).toList();

        Map<String, Object> body = new LinkedHashMap<>();
        body.put("query", query.q());
        body.put("terms", query.terms());
        body.put("filters", query.filters());
        body.put("total", page.total());
        body.put("offset", query.offset());
        body.put("limit", query.limit());
        body.put("results", results);
        ctx.header("X-Index-State", outcome.indexState());
        Http.json(ctx, body);
        record(requestId, ctx, 200, page.total(), start, outcome.indexState());
    }

    /** GET /books/{book_id} */
    public void book(Context ctx) throws Exception {
        long start = System.nanoTime();
        String requestId = identify(ctx);
        int bookId;
        try {
            bookId = Integer.parseInt(ctx.pathParam("book_id"));
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("book_id must be an integer");
        }
        if (bookId < 1) {
            throw new IllegalArgumentException("book_id must be positive");
        }
        if (!servable(ctx)) {
            record(requestId, ctx, 503, -1, start, "not_ready");
            return;
        }
        SearchRepository.Book book = backend.findBook(bookId);
        if (book == null) {
            Http.error(ctx, HttpStatus.NOT_FOUND, ApiError.notFound("Book " + bookId + " is not indexed"));
            record(requestId, ctx, 404, 0, start, "");
            return;
        }
        Http.json(ctx, book(book.bookId(), book.title(), book.author(), book.language(), book.year()));
        record(requestId, ctx, 200, 1, start, "");
    }

    /** GET /search/filters */
    public void filters(Context ctx) throws Exception {
        long start = System.nanoTime();
        String requestId = identify(ctx);
        if (!servable(ctx)) {
            record(requestId, ctx, 503, -1, start, "not_ready");
            return;
        }
        Http.json(ctx, backend.filterValues());
        record(requestId, ctx, 200, -1, start, "");
    }

    /**
     * GET /ready (internal): 200 when this replica can serve the published index state,
     * 503 otherwise. Used by the discovery service to decide whether to route to it.
     */
    public void ready(Context ctx) {
        SearchBackend.Readiness r = backend.readiness();
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("worker", worker);
        body.put("design", backend.design());
        body.put("ready", r.ready());
        body.put("reason", r.reason());
        body.put("details", r.details());
        ctx.status(r.ready() ? HttpStatus.OK : HttpStatus.SERVICE_UNAVAILABLE);
        Http.json(ctx, body);
    }

    // ----------------------------------------------------------------- helpers

    private String identify(Context ctx) {
        String id = ctx.header("X-Request-Id");
        if (id == null || id.isBlank()) {
            id = UUID.randomUUID().toString();
        }
        ctx.header("X-Request-Id", id);
        ctx.header("X-Served-By", worker);
        return id;
    }

    private boolean servable(Context ctx) {
        SearchBackend.Readiness r = backend.readiness();
        if (!r.ready()) {
            Http.error(ctx, HttpStatus.SERVICE_UNAVAILABLE,
                    new ApiError("not_ready", "This search replica is not ready: " + r.reason()));
        }
        return r.ready();
    }

    private void record(String requestId, Context ctx, int status, long total, long start, String indexState) {
        if (evidence != null) {
            evidence.request(requestId, ctx.path(), ctx.queryString(), status, total,
                    (System.nanoTime() - start) / 1_000_000.0, indexState);
        }
    }

    private static Map<String, Object> book(int bookId, String title, String author, String language, Integer year) {
        Map<String, Object> item = new LinkedHashMap<>();
        item.put("book_id", bookId);
        item.put("title", title);
        item.put("author", author);
        item.put("language", language);
        item.put("year", year);
        return item;
    }
}
