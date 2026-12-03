package com.zcj.common.memindex;

import com.hazelcast.partition.PartitionAware;

import java.io.Serializable;
import java.util.Objects;

/**
 * Key of one posting of the in-memory index (design B): term, book and generation.
 *
 * The partition key is the term, so all the postings of a term live in the same Hazelcast
 * partition (one primary member, one backup member): looking a term up touches one
 * partition, and the lookup can run on the member that owns it.
 *
 * The generation makes re-indexing atomic for readers: the new postings of a book are
 * written with a new generation and become visible only when the book entry switches to it.
 *
 * A plain class with getters (not a record) so that Hazelcast can query and index the
 * attribute {@code __key.term}.
 */
public final class PostingKey implements PartitionAware<String>, Serializable {

    private final String term;
    private final int bookId;
    private final long generation;

    public PostingKey(String term, int bookId, long generation) {
        this.term = term;
        this.bookId = bookId;
        this.generation = generation;
    }

    public String getTerm() {
        return term;
    }

    public int getBookId() {
        return bookId;
    }

    public long getGeneration() {
        return generation;
    }

    @Override
    public String getPartitionKey() {
        return term;
    }

    @Override
    public boolean equals(Object o) {
        return o instanceof PostingKey k && k.term.equals(term) && k.bookId == bookId && k.generation == generation;
    }

    @Override
    public int hashCode() {
        return Objects.hash(term, bookId, generation);
    }

    @Override
    public String toString() {
        return term + "/" + bookId + "/g" + generation;
    }
}
