package com.zcj.common.memindex;

import java.io.Serializable;
import java.util.List;

/**
 * Result of the lookup of one term, computed on the member that owns its partition.
 *
 * @param term      term looked up
 * @param member    member that executed the lookup (evidence of distributed execution)
 * @param partition Hazelcast partition of the term
 * @param hits      occurrences per (book, generation); normally one generation per book
 * @param micros    execution time on the member, in microseconds
 */
public record TermHits(String term, String member, int partition, List<Hit> hits, long micros)
        implements Serializable {

    public record Hit(int bookId, long generation, int occurrences) implements Serializable {
    }
}
