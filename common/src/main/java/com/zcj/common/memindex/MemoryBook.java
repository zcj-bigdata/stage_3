package com.zcj.common.memindex;

import java.io.Serializable;

/**
 * Entry of a published book in the in-memory index (design B). Writing this entry is the
 * publication: from then on, searches count the postings of {@code generation} for this
 * book, and only those.
 *
 * @param terms       number of distinct terms (= postings of this generation)
 * @param committedAt epoch milliseconds when the last posting was written
 * @param publishedAt epoch milliseconds when this entry was written
 */
public record MemoryBook(
        int bookId,
        String title,
        String author,
        String language,
        Integer year,
        long generation,
        int terms,
        String taskId,
        String worker,
        long committedAt,
        long publishedAt
) implements Serializable {
}
