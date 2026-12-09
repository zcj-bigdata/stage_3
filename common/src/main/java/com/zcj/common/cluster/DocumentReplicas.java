package com.zcj.common.cluster;

import com.hazelcast.core.HazelcastInstance;
import com.zcj.common.Datalake;
import com.zcj.common.GutenbergBook;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;

/**
 * Reads a confirmed document from any node of the cluster, so a worker that never ingested a
 * book (a new or replacement indexer, for instance) gets it without copying files by hand.
 *
 * <ol>
 *   <li>local datalake: used if its checksums match the {@link DocumentRecord};</li>
 *   <li>otherwise every holder of the record, live ones first, over HTTP
 *       ({@code GET <holder>/documents/{id}/header} and {@code /body}); the copy is accepted
 *       only if both checksums match, and is then cached in the local datalake (body first,
 *       header last, atomic renames) so the next read is local.</li>
 * </ol>
 * A book without a record has not been confirmed by ingestion and is reported as missing.
 */
public final class DocumentReplicas {

    private static final HttpClient CLIENT = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(3))
            .version(HttpClient.Version.HTTP_1_1)
            .build();

    /** Where a document came from: "local", or the URL of the holder it was copied from. */
    public record Fetched(GutenbergBook.Parts parts, String location) {
    }

    private DocumentReplicas() {
    }

    public static Optional<Fetched> fetch(HazelcastInstance hz, Datalake local, int bookId, Duration timeout)
            throws IOException {
        DocumentRecord record = hz.<Integer, DocumentRecord>getMap(Ingest.DOCUMENTS_MAP).get(bookId);
        if (record == null) {
            return Optional.empty();
        }
        Optional<GutenbergBook.Parts> stored = readLocal(local, bookId);
        if (stored.isPresent() && matches(record, stored.get())) {
            return Optional.of(new Fetched(stored.get(), "local"));
        }
        Set<String> live = hz.<String, String>getMap(Ingest.WORKERS_MAP).keySet();
        List<DocumentRecord.Holder> order = new ArrayList<>(record.liveHolders(live));
        record.holders().stream().filter(h -> !order.contains(h)).forEach(order::add);
        IOException last = null;
        for (DocumentRecord.Holder holder : order) {
            try {
                GutenbergBook.Parts parts = download(holder.url(), bookId, timeout);
                if (!matches(record, parts)) {
                    last = new IOException("copy of book " + bookId + " on " + holder.worker() + " has another checksum");
                    continue;
                }
                store(local, bookId, parts);
                return Optional.of(new Fetched(parts, holder.url()));
            } catch (IOException e) {
                last = e;
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IOException("interrupted while copying book " + bookId, e);
            }
        }
        throw new IOException("book " + bookId + " is confirmed but no holder could serve a valid copy"
                + (last == null ? "" : ": " + last.getMessage()), last);
    }

    public static GutenbergBook.Parts download(String baseUrl, int bookId, Duration timeout)
            throws IOException, InterruptedException {
        String header = get(baseUrl + "/documents/" + bookId + "/header", timeout);
        String body = get(baseUrl + "/documents/" + bookId + "/body", timeout);
        return new GutenbergBook.Parts(header, body);
    }

    private static String get(String url, Duration timeout) throws IOException, InterruptedException {
        HttpResponse<byte[]> response = CLIENT.send(HttpRequest.newBuilder(URI.create(url)).timeout(timeout).GET().build(),
                HttpResponse.BodyHandlers.ofByteArray());
        if (response.statusCode() != 200) {
            throw new IOException(url + " answered " + response.statusCode());
        }
        return new String(response.body(), StandardCharsets.UTF_8);
    }

    public static boolean matches(DocumentRecord record, GutenbergBook.Parts parts) {
        return record.headerSha256().equals(sha256(parts.header())) && record.bodySha256().equals(sha256(parts.body()));
    }

    /** Header and body of a complete book in a datalake (the header is written last). */
    public static Optional<GutenbergBook.Parts> readLocal(Datalake datalake, int bookId) throws IOException {
        Path header = datalake.headerPath(bookId);
        Path body = datalake.bodyPath(bookId);
        if (!Files.isRegularFile(header) || !Files.isRegularFile(body)) {
            return Optional.empty();
        }
        return Optional.of(new GutenbergBook.Parts(Files.readString(header, StandardCharsets.UTF_8),
                Files.readString(body, StandardCharsets.UTF_8)));
    }

    /**
     * Stores a book with the datalake's completion rule: each file is written to a temporary
     * name, forced to disk and renamed atomically; the body first and the header last.
     */
    public static void store(Datalake datalake, int bookId, GutenbergBook.Parts parts) throws IOException {
        Files.createDirectories(datalake.rangeDir(bookId));
        writeAtomically(datalake.bodyPath(bookId), parts.body());
        writeAtomically(datalake.headerPath(bookId), parts.header());
    }

    private static void writeAtomically(Path target, String content) throws IOException {
        Path tmp = target.resolveSibling(target.getFileName() + "." + UUID.randomUUID() + ".tmp");
        try {
            Files.write(tmp, content.getBytes(StandardCharsets.UTF_8));
            try (var channel = java.nio.channels.FileChannel.open(tmp, java.nio.file.StandardOpenOption.WRITE)) {
                channel.force(true);
            }
            SnapshotFiles.moveAtomically(tmp, target);
        } finally {
            Files.deleteIfExists(tmp);
        }
    }

    public static String sha256(String text) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256")
                    .digest(text.getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }
}
