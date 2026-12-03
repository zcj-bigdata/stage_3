# Re-indexing cost vs. datamart size (Stage 2 feedback)

**Question.** Does re-indexing a book get slower as the datamart grows, and does an index
on `postings(book_id)` remove that growth?

The 30- and 100-book pipeline runs of Stage 2 changed other conditions besides the number
of books, so their difference cannot be attributed to the document count alone. Here only
the starting size of the datamart changes: the same batch is applied to datamarts of
25, 50, 100 and 200 books, with and without `idx_postings_book`.

## Results (Java benchmark, 2026-12-03)

Host (`host.txt`): MacBook Air (MacBookAir10,1), Apple M1, 8 cores, 8 GB, macOS 14.6.1,
OpenJDK 25.0.2 (code compiled for Java 17). JMH 1.37, 1 fork, 3 warm-up and 5 measurement
iterations of 2 s; error = 99.9% confidence interval. Raw data: `delete_scaling_jmh.csv`.

| Books in the datamart | Postings | DELETE, no index (ms) | DELETE, with index (ms) | Re-index 5 books, no index (ms) | Re-index 5 books, with index (ms) |
|---:|---:|---:|---:|---:|---:|
| 25 | 168 980 | 12.9 ± 0.2 | 11.9 ± 0.1 | 460 ± 11 | 526 ± 9 |
| 50 | 337 960 | 21.4 ± 0.2 | 14.7 ± 0.1 | 601 ± 34 | 643 ± 20 |
| 100 | 675 920 | 36.0 ± 0.2 | 16.8 ± 0.2 | 846 ± 25 | 828 ± 12 |
| 200 | 1 351 840 | 62.4 ± 0.2 | 17.1 ± 0.1 | 1131 ± 9 | 1050 ± 70 |

**1. The index removes the scaling of the DELETE.** Without `idx_postings_book` the DELETE
scans the whole `postings` table (its primary key starts with `term`): its cost grows almost
linearly with the datamart (×4.8 from 25 to 200 books, about 0.28 ms per book already in
it). With the index it reads only the rows of the book: ×1.4 over the same range, and
3.6 times faster at 200 books.

**2. Re-indexing still grows with the datamart, for another reason.** With the same batch,
re-indexing takes 2 to 2.5 times as long at 200 books as at 25 (×2.5 without the index,
×2.0 with it).
Once the DELETE no longer scans the table, the cost is dominated by inserting the postings
into B-trees that grow with the datamart. The new index is one more B-tree to update on
every insert: up to 50 books it makes re-indexing slower (+14% at 25 books, +7% at 50);
from 100 books it is faster (−2% at 100, −7% at 200), a gain small compared with the
confidence intervals.

**3. Consequence for Stage 3.** The cost of updating a book depends on the size of the
datamart that receives it. Partitioning the index into shards (design A, one SQLite
datamart per shard) keeps each datamart at a fraction of the total index and therefore
bounds this cost as the corpus grows; design B has no per-book DELETE scan at all (old
generations are removed through the `__key.bookId` index of the in-memory map).

The difference with the Stage 2 pipeline runs (about 430 ms per book with 30 books and
900 ms or more with 100) is consistent with point 2, but those runs also changed other
conditions; this experiment isolates the size of the datamart.

## Java benchmark: how to reproduce

`indexing-service/src/test/java/com/zcj/indexing/DeleteScalingBenchmark.java` (JMH)

| Parameter | Values |
|-----------|--------|
| `startingBooks` | 25, 50, 100, 200 (the five sample books repeated with synthetic ids) |
| `postingsIndex` | `false` = Stage 2 schema, `true` = corrected schema |

| Benchmark | What it measures |
|-----------|------------------|
| `deleteOneBook` | `DELETE FROM postings WHERE book_id = ?` for one book, rolled back (size unchanged) |
| `reindexSameBatch` | Re-index the same 5 books already in the datamart (DELETE + INSERT, committed) |

```bash
./mvnw -q install -DskipTests -pl common -am
./mvnw -q -pl indexing-service test-compile exec:exec \
  -Dbenchmark.args="DeleteScalingBenchmark -rf csv -rff docs/benchmarks/indexing/delete-scaling/delete_scaling_jmh.csv"
```

The host is recorded in `host.txt` next to the CSV.

## Preliminary check (Python sqlite3, not the Java service; superseded by the results above)

`sqlite_simulation.py` reproduces the `postings` schema and the tokenizer with Python's
`sqlite3` and times the DELETE of one book (median of 7, rolled back). It was run on a
Linux cloud container, not on the lab host, so only the trend is meaningful:

| Books | Postings | DELETE without index (ms) | DELETE with index (ms) |
|------:|---------:|--------------------------:|-----------------------:|
| 25 | 168 980 | 13.2 | 15.2 |
| 50 | 337 960 | 23.1 | 17.2 |
| 100 | 675 920 | 35.7 | 22.5 |
| 200 | 1 351 840 | 70.3 | 18.6 |

(`sqlite_simulation.csv`. A single run with 7 repetitions per point; the values with the
index fluctuate by a few ms between runs, the linear growth without it is stable.)

Without the index the DELETE scans the whole `postings` table (the primary key starts with
`term`), so its cost grows linearly with the datamart. With the index it reads only the
rows of the book. The remaining growth comes from maintaining two B-trees, not from a full
scan. With very small datamarts (25 books) the index costs slightly more, because the
DELETE also has to update it.
