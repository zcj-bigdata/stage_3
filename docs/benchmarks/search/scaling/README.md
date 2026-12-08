# Search cost vs. index size: more threads or less work per query? (Stage 2 feedback)

**Question.** The Stage 2 benchmark showed that frequent words are the slowest queries
(66 ms for `the` with 200 books, against 1 ms for `darcy`), because the search counts the
occurrences in the `positions` string of every posting it reads. How does that cost grow as
documents accumulate, and what helps more: adding threads, or reducing the work per query?

**Method.**

- `SearchScalingBenchmark` (JMH, `search-service/src/test/java/.../benchmark`): the SQL of the
  Stage 2 search (AND of the terms, count + first page of 20, hits desc / book_id) on
  datamarts of **50, 100, 200 and 400 books** (copies of the five sample books with
  synthetic ids), for a rare word (`darcy`), a frequent word (`the`) and a six-word
  sentence (`it was the best of times`).
- Two ways of counting the occurrences, **same answers** (checked in the setup):
  `positions` = Stage 2 (length of the positions string of every posting);
  `frequency` = a precomputed `frequency` column in `postings` (one integer per posting).
- `-t 1` and `-t 4` (each thread with its own connection). 5 warm-up + 10 measurement
  iterations of 1 s, 2 forks (20 samples), heap 1 GB; error = 99.9% confidence interval.
- `SearchSelectivity`: matching books, postings read and positions counted per query.
- Host: Intel Core Ultra 7 155H (16 cores, 22 logical CPUs), 16 GB, SSD, Windows 11 plugged
  in, Java 21.0.5. Branch `search-cluster` of `stage_3`.

```bash
./mvnw -q -pl search-service -am test-compile exec:exec -Dbenchmark.main=com.zcj.search.benchmark.SearchSelectivity \
    -Dbenchmark.args="docs/benchmarks/search/scaling/selectivity.csv"
./mvnw -q -pl search-service -am test-compile exec:exec -Dbenchmark.main=org.openjdk.jmh.Main \
    -Dbenchmark.args="SearchScalingBenchmark -t 1 -rf csv -rff docs/benchmarks/search/scaling/search_scaling_t1.csv"
# and the same with -t 4
```

Files: `selectivity.csv`, `search_scaling_t1.csv`, `search_scaling_t4.csv` and their `.log`.

## Selectivity (work per query)

| Books | Query | Matching books | Postings read | Positions counted |
|------:|-------|--------------:|--------------:|------------------:|
| 100 | darcy | 20 | 20 | 8 640 |
| 100 | the | 100 | 100 | 483 840 |
| 100 | six words | 100 | 600 | 1 021 580 |
| 400 | darcy | 80 | 80 | 34 560 |
| 400 | the | 400 | 400 | 1 935 360 |
| 400 | six words | 400 | 2 400 | 4 086 320 |

Every quantity doubles when the corpus doubles: `the` appears in every book and has
~4 800 positions per book; `darcy` is in one book of five.

## Time per query (ms/op, mean ± 99.9% CI)

| Query | Books | positions, 1 thread | frequency, 1 thread | positions, 4 threads | frequency, 4 threads |
|-------|------:|------:|------:|------:|------:|
| darcy | 100 | 0.73 ± 0.04 | 0.29 ± 0.02 | 0.86 ± 0.02 | 0.41 ± 0.01 |
| darcy | 200 | 1.34 ± 0.05 | 0.59 ± 0.03 | 1.68 ± 0.04 | 0.94 ± 0.02 |
| darcy | 400 | 2.67 ± 0.10 | 1.05 ± 0.04 | 3.36 ± 0.32 | 1.96 ± 0.04 |
| the | 100 | 49.7 ± 3.5 | 6.2 ± 0.4 | 60.7 ± 4.7 | 17.5 ± 0.4 |
| the | 200 | 89.5 ± 5.7 | 12.9 ± 0.8 | 113.4 ± 11.1 | 32.9 ± 1.3 |
| the | 400 | 176.9 ± 10.7 | 25.4 ± 1.5 | 235.1 ± 19.6 | 59.4 ± 2.2 |
| six words | 100 | 107.3 ± 8.2 | 18.6 ± 1.0 | 127.1 ± 12.0 | 51.3 ± 1.7 |
| six words | 200 | 199.7 ± 11.4 | 37.7 ± 1.7 | 269.0 ± 24.1 | 95.1 ± 4.8 |
| six words | 400 | 367.4 ± 13.3 | 75.2 ± 3.5 | 514.6 ± 47.7 | 178.7 ± 5.7 |

The 50-book configurations do not follow the trend (`the` 15.7 ms, the six-word query
140 ms, slower than with 100 books, while with 4 threads it took 75 ms per operation); they
were the first configurations of the run and are left out of the conclusions. They are in
the CSV files.

## Findings

1. **The cost grows linearly with the number of documents.** From 100 to 400 books the
   time of every query (1 thread) is multiplied by 3.4–4.1, like the postings and
   positions it reads (×4). With a real corpus, frequent words keep appearing in every new book, so their
   queries keep getting slower in proportion to the corpus.
2. **Reducing the work per query helps more than threads for frequent words.** With the
   `frequency` column, `the` is **7.0–8.0 times faster** and the six-word query **4.9–5.8
   times**, at every size; the rare word gains 2.3–2.5 times. The answers are identical.
3. **Threads multiply the throughput by about 3 with 4 threads** (positions: 2.9–3.4×,
   computed as 4 × t1 / t4), and that gain does not change with the size either.
   With the `frequency` column the thread gain falls to 1.4–1.7× for the frequent queries:
   once the CPU work per posting is removed, the threads compete for reading the same
   pages (memory and SQLite), not for computation.
4. **Neither changes the slope.** Both are constant factors: the time still doubles when
   the corpus doubles. Only reading fewer postings per node changes how the cost grows,
   which is what partitioning does in Stage 3: with design A each replica holds every
   shard and queries them one after another, so the work per query is the same as with one
   datamart; querying the shards in parallel, or spreading them over nodes (as the term
   lookups of design B do), divides the postings each node reads.

**Limitations.** Copies of five books: the vocabulary does not grow as in a real corpus
(new rare words), only the number of books per word. One host, one run per configuration
(20 JMH samples each). The `frequency` column was added to a copy of the datamart for the
benchmark; the services still use the Stage 2 schema.
