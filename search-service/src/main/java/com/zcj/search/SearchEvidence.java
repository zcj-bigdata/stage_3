package com.zcj.search;

import java.io.BufferedWriter;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Instant;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Evidence of the work done by one search replica, as CSV files in {@code EVIDENCE_DIR}:
 *
 * <pre>
 *   &lt;worker&gt;-search-requests.csv   one row per request served (the search column of the
 *                                   node-by-task matrix): request_id, at, worker, design,
 *                                   path, query, status, total, millis, index_state
 *   &lt;worker&gt;-search-events.csv     readiness changes and index loads of this replica
 * </pre>
 *
 * Rows are buffered and flushed every second, so that writing the evidence does not slow
 * down the requests it records (a crash loses at most the last second of rows).
 */
public class SearchEvidence implements AutoCloseable {

    private final String worker;
    private final String design;
    private final BufferedWriter requests;
    private final BufferedWriter events;
    private final ScheduledExecutorService flusher;

    public SearchEvidence(Path dir, String worker, String design) throws IOException {
        this.worker = worker;
        this.design = design;
        Files.createDirectories(dir);
        this.requests = open(dir.resolve(worker + "-search-requests.csv"),
                "request_id,at,worker,design,path,query,status,total,millis,index_state");
        this.events = open(dir.resolve(worker + "-search-events.csv"), "at,worker,design,event,detail");
        this.flusher = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "search-evidence-flush");
            t.setDaemon(true);
            return t;
        });
        flusher.scheduleAtFixedRate(this::flush, 1, 1, TimeUnit.SECONDS);
    }

    public synchronized void request(String requestId, String path, String query, int status, long total,
                                     double millis, String indexState) {
        write(requests, String.join(",", csv(requestId), Instant.now().toString(), csv(worker), design,
                csv(path), csv(query == null ? "" : query), Integer.toString(status), Long.toString(total),
                String.format(java.util.Locale.ROOT, "%.2f", millis), csv(indexState)));
    }

    public synchronized void event(String event, String detail) {
        write(events, String.join(",", Instant.now().toString(), csv(worker), design, csv(event), csv(detail)));
        flush();
    }

    public synchronized void flush() {
        try {
            requests.flush();
            events.flush();
        } catch (IOException ignored) {
            // evidence is best effort, it never fails a request
        }
    }

    @Override
    public synchronized void close() {
        flusher.shutdownNow();
        flush();
        try {
            requests.close();
            events.close();
        } catch (IOException ignored) {
            // closing
        }
    }

    private static BufferedWriter open(Path file, String header) throws IOException {
        boolean exists = Files.exists(file) && Files.size(file) > 0;
        BufferedWriter writer = Files.newBufferedWriter(file, StandardCharsets.UTF_8,
                StandardOpenOption.CREATE, StandardOpenOption.APPEND);
        if (!exists) {
            writer.write(header);
            writer.newLine();
            writer.flush();
        }
        return writer;
    }

    private static void write(BufferedWriter writer, String line) {
        try {
            writer.write(line);
            writer.newLine();
        } catch (IOException ignored) {
            // best effort
        }
    }

    static String csv(String value) {
        if (value == null) {
            return "";
        }
        if (value.contains(",") || value.contains("\"") || value.contains("\n")) {
            return "\"" + value.replace("\"", "\"\"").replace("\n", " ") + "\"";
        }
        return value;
    }
}
