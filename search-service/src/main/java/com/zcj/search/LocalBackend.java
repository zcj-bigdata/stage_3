package com.zcj.search;

import java.util.Map;

/** Stage 2 backend: one SQLite datamart on the local disk, always ready. */
public class LocalBackend implements SearchBackend {

    private final SearchRepository repository;

    public LocalBackend(SearchRepository repository) {
        this.repository = repository;
    }

    @Override
    public Outcome search(SearchQuery query) throws Exception {
        return new Outcome(repository.search(query), "local");
    }

    @Override
    public SearchRepository.Book findBook(int bookId) throws Exception {
        return repository.findBook(bookId);
    }

    @Override
    public Map<String, Object> filterValues() throws Exception {
        return repository.filterValues();
    }

    @Override
    public Readiness readiness() {
        return new Readiness(true, "local datamart", Map.of());
    }

    @Override
    public String design() {
        return "local";
    }
}
