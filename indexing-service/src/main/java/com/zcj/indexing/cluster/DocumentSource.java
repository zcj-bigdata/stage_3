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
