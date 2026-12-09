package com.zcj.indexing.cluster;

import com.zcj.common.Datalake;

import java.io.IOException;
import java.nio.file.Files;
import java.util.Optional;

/**
 * Where an indexer reads the document of a book. A task is only enqueued once ingestion
 * has stored the document where every indexer can read it; how that storage is shared
 * between nodes is decided by ingestion (shared folder, replicated datalake, HTTP...).
 * A new implementation of this interface is the only change the indexer needs for it.
 */
public interface DocumentSource {

    record Document(int bookId, String header, String body, String location) {
    }

    /** The document, or empty if it is not (yet) available. */
    Optional<Document> fetch(int bookId) throws IOException;

    /**
     * Documents confirmed by the distributed ingestion (Stage 3): the local datalake when it
     * holds a verified copy, otherwise a copy downloaded from any holder registered in
     * {@code ingest-documents} (checksums verified, then cached locally). A book that is not
     * confirmed yet is reported as missing, so the task is retried. Books written directly in
     * the local datalake without ingestion (the controlled corpus of {@code PrepareCorpus})
     * are still read from it.
     */
    static DocumentSource cluster(com.hazelcast.core.HazelcastInstance hz, Datalake datalake) {
        DocumentSource local = datalake(datalake);
        java.time.Duration timeout = java.time.Duration.ofSeconds(20);
        return bookId -> {
            var fetched = com.zcj.common.cluster.DocumentReplicas.fetch(hz, datalake, bookId, timeout);
            if (fetched.isPresent()) {
                var parts = fetched.get().parts();
                String location = fetched.get().location().equals("local")
                        ? datalake.bodyPath(bookId).toString() : fetched.get().location();
                return Optional.of(new Document(bookId, parts.header(), parts.body(), location));
            }
            return local.fetch(bookId);
        };
    }

    /** Datalake folder visible from this node (local or mounted from a shared file system). */
    static DocumentSource datalake(Datalake datalake) {
        return bookId -> {
            var header = datalake.headerPath(bookId);
            var body = datalake.bodyPath(bookId);
            // The header is renamed last by ingestion: if it exists, the book is complete
            if (!Files.isRegularFile(header) || !Files.isRegularFile(body)) {
                return Optional.empty();
            }
            return Optional.of(new Document(bookId, Files.readString(header), Files.readString(body),
                    body.toString()));
        };
    }
}
