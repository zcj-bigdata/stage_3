package com.zcj.search;

import com.zcj.common.Config;
import com.zcj.common.Database;
import com.zcj.common.Http;
import io.javalin.Javalin;

import java.sql.Connection;
import java.util.function.Consumer;

/**
 * Search Service: keyword search over the inverted index with optional
 * author, language and year filters and pagination.
 *
 * Front-end API:
 *   GET /search?q=&author=&language=&year=&offset=&limit=
 *   GET /books/{book_id}
 *   GET /search/filters
 *
 * Internal:
 *   GET /status     liveness (the process is running)
 *   GET /ready      readiness (it can serve the published index state): 200 or 503
 *
 * Configuration (environment variables):
 *   SEARCH_DESIGN   unset or "local": Stage 2 single datamart; "A" or "B": Stage 3 cluster
 *                   replica (see {@link com.zcj.search.cluster.SearchClusterSettings})
 *   PORT            default 7003
 *   DB_PATH         default datamarts/search.db
 *   SEARCH_THREADS  maximum number of request threads (default 200, Javalin's default)
 *   SEARCH_REUSE_CONNECTIONS  true (default): each request thread reuses its own SQLite
 *                   connection; false: a new connection is opened for every request
 *   CORS_ORIGIN     origin allowed for a browser front-end (default: any origin)
 */
public class App {

    public static void main(String[] args) throws Exception {
        String design = Config.get("SEARCH_DESIGN", "local").trim();
        if (!design.isEmpty() && !design.equalsIgnoreCase("local")) {
            com.zcj.search.cluster.SearchClusterApp.main(args);
            return;
        }
        start(Config.port(Config.SEARCH_PORT), Config.dbPath(), Config.getInt("SEARCH_THREADS", 200),
                Boolean.parseBoolean(Config.get("SEARCH_REUSE_CONNECTIONS", "true")));
    }

    public static Javalin start(int port, String dbPath, int maxThreads) throws Exception {
        return start(port, dbPath, maxThreads, true);
    }

    public static Javalin start(int port, String dbPath, int maxThreads, boolean reuseConnections) throws Exception {
        // The tables are created here too so that the service starts before the first indexing
        try (Connection conn = Database.open(dbPath)) {
            Database.createSchema(conn);
        }
        SearchController controller = new SearchController(new SearchRepository(dbPath, reuseConnections));
        return start(port, controller, maxThreads, app -> {
        });
    }

    /**
     * Starts the HTTP server of a search replica with any backend. {@code extraRoutes}
     * registers the internal endpoints of a particular design.
     */
    public static Javalin start(int port, SearchController controller, int maxThreads,
                                Consumer<Javalin> extraRoutes) {
        String corsOrigin = Config.get("CORS_ORIGIN", "*");

        Javalin app = Http.create("search-service", config -> {
            config.jetty.threadPool = new org.eclipse.jetty.util.thread.QueuedThreadPool(maxThreads, Math.min(8, maxThreads));
            config.bundledPlugins.enableCors(cors -> cors.addRule(rule -> {
                if ("*".equals(corsOrigin)) {
                    rule.anyHost();
                } else {
                    rule.allowHost(corsOrigin);
                }
            }));
        });

        app.get("/search", controller::search);
        app.get("/search/filters", controller::filters);
        app.get("/books/{book_id}", controller::book);
        app.get("/ready", controller::ready);
        extraRoutes.accept(app);

        return app.start(port);
    }
}
