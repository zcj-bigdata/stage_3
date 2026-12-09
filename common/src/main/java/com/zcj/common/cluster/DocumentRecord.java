package com.zcj.common.cluster;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;

/**
 * A document confirmed by ingestion ({@link Ingest#DOCUMENTS_MAP}, key = book id). Writing
 * this entry is the <b>completion point</b> of ingestion: the header and the body are stored,
 * flushed to disk and verified by checksum on every node in {@code holders}, and only then
 * is the indexing task enqueued.
 *
 * @param bookId       the book
 * @param headerSha256 sha256 of the header text (UTF-8)
 * @param bodySha256   sha256 of the body text (UTF-8)
 * @param bodyBytes    size of the body in bytes
 * @param taskId       ingestion task that stored it (evidence)
 * @param ingestedBy   worker that downloaded it from the source
 * @param storedAt     epoch ms when the first copy was on disk
 * @param confirmedAt  epoch ms when every replica was stored (completion point)
 * @param holders      nodes that keep a verified copy and serve it over HTTP
 */
public record DocumentRecord(int bookId, String headerSha256, String bodySha256, long bodyBytes,
                             String taskId, String ingestedBy, long storedAt, long confirmedAt,
                             List<Holder> holders) implements Serializable {

    /** A node that keeps a copy: its worker id and the base URL of its ingestion service. */
    public record Holder(String worker, String url) implements Serializable {
    }

    public DocumentRecord {
        holders = List.copyOf(holders);
    }

    public boolean heldBy(String worker) {
        return holders.stream().anyMatch(h -> h.worker().equals(worker));
    }

    /** Holders whose worker is alive ({@code live} = keys of {@link Ingest#WORKERS_MAP}). */
    public List<Holder> liveHolders(Set<String> live) {
        return holders.stream().filter(h -> live.contains(h.worker())).toList();
    }

    public DocumentRecord withHolder(Holder holder) {
        if (heldBy(holder.worker())) {
            return this;
        }
        List<Holder> more = new ArrayList<>(holders);
        more.add(holder);
        return new DocumentRecord(bookId, headerSha256, bodySha256, bodyBytes, taskId, ingestedBy, storedAt,
                confirmedAt, more);
    }
}
