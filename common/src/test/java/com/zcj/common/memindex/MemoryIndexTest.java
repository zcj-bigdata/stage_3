package com.zcj.common.memindex;

import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;

/** Query logic of design B without a cluster: generations, AND, filters, ranking, pagination. */
class MemoryIndexTest {

    private static MemoryBook book(int id, String author, String language, Integer year, long generation) {
        return new MemoryBook(id, "Title " + id, author, language, year, generation, 10, "t", "w", 0, 0);
    }

    private static TermHits term(String term, TermHits.Hit... hits) {
        return new TermHits(term, "member", 0, List.of(hits), 0);
    }

    @Test
    void countsOccurrencesFromThePositionsList() {
        assertEquals(0, MemoryIndex.occurrences(""));
        assertEquals(1, MemoryIndex.occurrences("7"));
        assertEquals(3, MemoryIndex.occurrences("1,20,300"));
    }

    @Test
    void onlyBooksWithEveryTermAreCandidates() {
        List<TermHits> perTerm = List.of(
                term("holmes", new TermHits.Hit(1661, 1, 5), new TermHits.Hit(84, 1, 1)),
                term("watson", new TermHits.Hit(1661, 1, 3)));
        assertEquals(Set.of(1661), MemoryIndex.candidates(perTerm));
    }

    @Test
    void onlyThePublishedGenerationIsCounted() {
        // Book 1342 is being re-indexed: generation 2 is written but the entry still says 1
        List<TermHits> perTerm = List.of(term("darcy",
                new TermHits.Hit(1342, 1, 432), new TermHits.Hit(1342, 2, 999)));
        List<MemoryIndex.Result> results = MemoryIndex.combine(perTerm,
                Map.of(1342, book(1342, "Jane Austen", "en", 1998, 1)));
        assertEquals(1, results.size());
        assertEquals(432, results.get(0).hits());

        // A book whose published generation lacks one of the terms does not match
        List<TermHits> twoTerms = List.of(
                term("darcy", new TermHits.Hit(1342, 1, 432)),
                term("bennet", new TermHits.Hit(1342, 2, 300)));
        assertEquals(List.of(), MemoryIndex.combine(twoTerms, Map.of(1342, book(1342, "Jane Austen", "en", 1998, 1))));
    }

    @Test
    void filtersRankingAndPaginationFollowStage2() {
        List<MemoryIndex.Result> matches = List.of(
                new MemoryIndex.Result(98, "A Tale", "Charles Dickens", "en", 1994, 50),
                new MemoryIndex.Result(1661, "Holmes", "Arthur Conan Doyle", "en", 1999, 80),
                new MemoryIndex.Result(84, "Frankenstein", "Mary Shelley", "en", 1993, 50),
                new MemoryIndex.Result(5, "Otro", "Autor", "es", 2001, 90));

        MemoryIndex.Page all = MemoryIndex.rank(matches, null, null, null, 0, 20);
        assertEquals(List.of(5, 1661, 84, 98), all.results().stream().map(MemoryIndex.Result::bookId).toList());

        assertEquals(List.of(1661), MemoryIndex.rank(matches, "DOYLE", "en", 1999, 0, 20)
                .results().stream().map(MemoryIndex.Result::bookId).toList());
        assertEquals(3, MemoryIndex.rank(matches, null, "EN", null, 0, 20).total());

        MemoryIndex.Page second = MemoryIndex.rank(matches, null, null, null, 2, 2);
        assertEquals(4, second.total());
        assertEquals(List.of(84, 98), second.results().stream().map(MemoryIndex.Result::bookId).toList());
        assertEquals(List.of(), MemoryIndex.rank(matches, null, null, null, 10, 2).results());
    }
}
