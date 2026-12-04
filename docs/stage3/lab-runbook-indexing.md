# Lab runbook — indexing experiments

Owner: Zayra Penya Juan. Everything here can be copied and pasted. It covers the indexing
part of the comparison (throughput, latency, freshness of design B, resources, fault tests,
integrity, node-by-task evidence). The freshness of design A also needs the search replicas
(Claudia): add their URLs to `--backends` when they exist.

## 0. Before the lab day

- [ ] The same commit of `main` on every computer: `git pull && ./mvnw -q package -DskipTests`.
- [ ] Java 17 or newer on every computer (`java -version`).
- [ ] The IP address of every computer (`ipconfig getifaddr en0` on macOS, `hostname -I` on Linux).
- [ ] Ports open between the computers: **5701** (Hazelcast) and **7002** (HTTP of the indexers).
      On macOS, accept the firewall prompt for Java the first time.
- [ ] Clocks: not required (all times are taken on the benchmark computer), but note `date -u`
      on every computer in the lab notes.

## 1. Roles

Write the real addresses here before starting.

| Role | Computer | IP |
|------|----------|----|
| Indexer 1 | | |
| Indexer 2 | | |
| Indexer 3 (3n, 4n) | | |
| Indexer 4 (4n) | | |
| Benchmark (not an indexer) | | |

The benchmark computer only runs `deploy/tool.sh` (a Hazelcast client: it stores no data).

## 2. Once per computer: configuration and corpus

On **every** computer (indexers and benchmark):

```bash
cd ~/stage_3
cp deploy/lab/cluster.env.example deploy/lab/cluster.env
# edit deploy/lab/cluster.env: DESIGN, CLUSTER, MEMBERS (the indexers of this configuration)
deploy/lab/corpus.sh
```

`corpus.sh` prints the sha256 of the corpus file: it must be **the same on every computer**
(same documents without copying files). The corpus is prepared once and reused in every run,
because every run starts a fresh cluster.

## 3. One run

A run is one design × one configuration × one repetition. Run id: `<design>-<n>n-r<k>`
(`A-2n-r1`, `B-3n-r2`; `r0` = warm-up, not reported).

1. In `deploy/lab/cluster.env` of every computer: `DESIGN`, `CLUSTER=zcj-<run-id>`
   (a new cluster name per run gives a clean cluster) and `MEMBERS` = the indexers of
   this configuration.
2. On each indexer of the configuration (one terminal each):
   ```bash
   deploy/lab/indexer.sh <ip-of-this-computer>
   ```
   Wait for `acquired shard` lines; check `curl http://<ip>:7002/index/cluster/status`:
   `cluster_members` = number of indexers and the four shards owned.
3. On the benchmark computer:
   ```bash
   . deploy/lab/cluster.env
   RUN=A-2n-r1                       # change per run
   INDEXERS=http://10.0.0.11:7002,http://10.0.0.12:7002
   deploy/tool.sh IndexBenchmark --run-id $RUN --design $DESIGN \
       --corpus docs/benchmarks/stage3/corpus-${CORPUS_FIRST_ID}-${CORPUS_BOOKS}.csv \
       --cluster $CLUSTER --members $MEMBERS --indexers $INDEXERS \
       --backends memory --freshness-sample 20 --out docs/benchmarks/stage3 \
       --note "lab, <n> computers, <models>"
   ```
   Design A: `--backends ""` until the search replicas exist, then their URLs, e.g.
   `--backends "http://10.0.0.21:7003/search?q={q}&limit=5,http://10.0.0.22:7003/search?q={q}&limit=5"`.
4. Integrity and node-by-task evidence:
   ```bash
   deploy/tool.sh IntegrityCheck --design $DESIGN \
       --corpus docs/benchmarks/stage3/corpus-${CORPUS_FIRST_ID}-${CORPUS_BOOKS}.csv \
       --expected docs/benchmarks/stage3/$RUN/books.csv --cluster $CLUSTER --members $MEMBERS \
       --out docs/benchmarks/stage3/$RUN/integrity.csv
   deploy/tool.sh NodeTaskMatrix --indexers $INDEXERS --run $RUN \
       --out docs/benchmarks/stage3/$RUN/node-task-matrix-indexing.csv
   ```
   Design B only: `curl -s http://<ip>:7002/index/placement > docs/benchmarks/stage3/$RUN/placement.json`
5. Stop every indexer (Ctrl+C). Copy `deploy/lab/cluster.env` to
   `docs/benchmarks/stage3/$RUN/cluster.env`.

## 4. Run plan

| Design | Configuration | Runs | Notes |
|--------|---------------|------|-------|
| A, B | 1n (baseline) | r0 (warm-up), r1, r2, r3 | one member: no Hazelcast backup |
| A, B | 2n | r0, r1, r2, r3 | required minimum |
| A, B | 3n | r0, r1, r2, r3 | scaling |
| A, B | 4n | r0, r1, r2, r3 | only if there are 4 indexer computers; otherwise say so |

Alternate the designs (A-2n-r1, B-2n-r1, A-2n-r2, ...) so that a change in the lab during the
day affects both. About 1–2 minutes per run with 200 books.

## 5. Fault tests (both designs; with the group's fault scenarios)

Use more books (`CORPUS_BOOKS=1000`, prepare the corpus again with `corpus.sh`) so that the
run lasts while the fault happens. Run ids: `<design>-fault1-r<k>` (one node),
`<design>-fault2-r<k>` (two nodes, needs ≥ 3 indexers; beyond one backup: **limit test**).

1. Start the indexers and the benchmark as in a normal run.
2. Integrity **during** the fault and **after** recovery need a second terminal on the
   benchmark computer.
3. 10–15 s after the start, on the chosen indexer: `kill -9 <pid of java>` (or unplug the
   cable) and write down **time (UTC), host, its shards** (`owned_shards` in its last status)
   in `docs/benchmarks/stage3/$RUN/fault.txt`.
4. While it is down: `IntegrityCheck ... --members <surviving members> --out .../integrity-during.csv`.
5. Restart the stopped indexer (`deploy/lab/indexer.sh <ip>`): it joins, gets shards again
   (rebalancing) and can receive work again. Write down the time.
6. When the benchmark ends: `IntegrityCheck ... --out .../integrity-after.csv` and
   `NodeTaskMatrix`.
7. Save the logs of every indexer (`data/lab/<id>.log`) in `docs/benchmarks/stage3/$RUN/logs/`:
   `acquired shard`, `rebuilt shard`, `synchronized shard`, `expired on ... requeued` are the
   takeover timeline.

Optional, recovery trade-off: repeat `A-fault1` and `B-fault1` with `TASK_LEASE_SECONDS=20`
and `60` (the slowest books after a fault wait for this lease; a lease shorter than an indexing
batch would repeat work).

## 6. After every block of runs

```bash
git add docs/benchmarks/stage3
git commit -m "Lab runs <ids>"
git push origin main
```

## 7. For the video (indexing part, 60–90 s)

- The indexers on two computers: `/index/cluster/status` of both (owned shards, members).
- A benchmark run finishing (`[BENCHMARK] ... published`) and `NodeTaskMatrix` showing tasks
  executed by each computer.
- Design B: `/index/placement` (partitions and backups per member) and
  `/index/memory/search?q=darcy` with the member of every lookup.
- The fault: `kill -9` of one indexer, `acquired shard` on the survivor, and the integrity
  report after recovery (`OK=…, MISSING=0`).
