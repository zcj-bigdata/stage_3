package com.zcj.ingestion;

import com.zcj.common.GutenbergBook;

/**
 * Where the raw text of a book comes from: Project Gutenberg in a normal run,
 * or the {@code sample_data/} folder to test the pipeline without internet.
 */
public interface BookSource {

    /**
     * Returns the complete raw text of the book (header, body and footer).
     *
     * @throws IngestionException NOT_FOUND if the book does not exist,
     *                            UPSTREAM if the source could not be reached
     */
    String fetch(int bookId) throws IngestionException;

    /**
     * Header and body of the book, as stored in the datalake. By default the raw text is split
     * at the Gutenberg markers; a source that produces the parts directly (the controlled
     * corpus of Stage 3) overrides it.
     *
     * @throws IngestionException INVALID_BOOK if the markers are missing, or as {@link #fetch}
     */
    default GutenbergBook.Parts fetchParts(int bookId) throws IngestionException {
        String raw = fetch(bookId);
        try {
            return GutenbergBook.split(raw);
        } catch (IllegalArgumentException e) {
            throw new IngestionException(IngestionException.Kind.INVALID_BOOK,
                    "Gutenberg start/end markers not found in book " + bookId);
        }
    }

    /** Short description shown in the logs, e.g. "https://www.gutenberg.org". */
    String describe();
}
