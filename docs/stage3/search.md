# Stage 3 — Search replicas, discovery and routing

Owner: Claudia Álvarez González. Code: `search-service` (packages `com.zcj.search`,
`com.zcj.search.cluster`, `com.zcj.search.tools`) and `deploy/gateway`. The indexing side
and its contract are in [indexing.md](indexing.md).

## Overview

```text
  front-end / load client
          │  GET /api/search?q=...                       public API (only this)
          ▼
  ┌──────────────────────────────┐      readiness checks       ┌───────────┐
  │ Nginx  (gateway :8080)       │◄── upstream rendered by ────│  Consul   │◄── PUT /v1/agent/service/register
  │ /api/<route> → /<route>      │    consul-template          │  (:8500)  │    by every search replica
  └──────────────┬───────────────┘    (only passing checks)    └─────┬─────┘
                 │ round robin over READY replicas                    │ GET /ready every 1 s
        ┌────────┴─────────┐                                          │
        ▼                  ▼                                          │
  search replica      search replica   ◄──────────────────────────────┘
  (lite member)       (lite member)        Hazelcast cluster (data members = indexers)
   design A: local copy of every shard   │   design B: lookups on the owners of the terms
```

Every search replica:

- serves the **Stage 2 front-end contract** (`/search`, `/search/filters`, `/books/{id}`),
  so the answers of both designs can be compared field by field;
- joins the Hazelcast cluster as a **lite member**: it reads the manifest, the snapshot
  holders and the in-memory index, but it owns no partition, so adding or removing a
  search replica never moves index data or coordination entries;
- registers itself in **Consul** when it starts (`CONSUL_URL`), with an HTTP check on
  `GET /ready`; the gateway routes only to replicas whose check passes;
- answers `503 not_ready` (common error format) when it is not ready, so a request that
  reaches it between two checks is retried by Nginx on another replica.

The same jar runs either design: `SEARCH_DESIGN=A|B` (unset = Stage 2 single datamart).
Every setting is an environment variable (`SearchClusterSettings`), so any worker can
become a search replica without source changes (`deploy/lab/search.sh`).

## Design A: complete local copies of the shards (`ShardReplica`)

- Follows `index-manifest` with an entry listener and, in case an event is lost, a poll
  every `MANIFEST_POLL_SECONDS` (2 s).
- When the manifest points to a newer version of a shard (`ShardVersion.supersedes`), it
  downloads it from the publishing indexer or, if that node is gone, from **any holder**
  in `index-snapshot-holders` (other search replicas included), checks the sha256 and the
  number of books, and switches to it in one step: a query uses one consistent set of
  shard versions, never a partial file.
- The copy is opened as an **immutable, read-only SQLite file** (`?mode=ro&immutable=1`):
  not a single byte changes, so the replica can serve it to other nodes with the same
  checksum (`GET /index/snapshots/{shard}/{version}`, internal). Opening it normally made
  SQLite rewrite the journal mode in the file header and broke the checksum; this was
  found by the cluster test.
- A query runs on every shard: each shard returns its first `offset + limit` matches,
  totals are added and the pages are merged with the Stage 2 ordering (hits desc, book_id).
- Every start empties `SEARCH_DATA_DIR`: each run starts from no copy (comparable
  baseline), and a stale file from another cluster can never be served.

**Ready** when (1) the manifest was read less than `SEARCH_MAX_STALENESS_SECONDS` ago,
(2) every shard of the manifest is loaded and its file exists, and (3) no shard has been
behind a newer published version for longer than `SEARCH_MAX_STALENESS_SECONDS` (30 s).
The indexing contract says "a version ≥ the manifest's"; applied literally, every
publication would make *all* replicas unready at the same time until they download it. The
staleness bound keeps a replica in the pool while it catches up with a normal publication
and removes it if it falls behind (downloads failing, cluster lost). The delay between a
publication and the moment each replica serves it is measured (freshness).

## Design B: distributed in-memory index (`MemoryBackend`)

- No local index: every query calls `MemoryIndex.search`, which looks up each term on the
  member that owns its partition and brings back only occurrence counts.
- **Ready** when the replica is a running member, the cluster has at least one data member
  and every partition has an owner. `cluster_safe` (backups in sync) is reported but not
  required: queries keep working while backups are re-created after a failure.
- A book is visible as soon as the indexer writes its entry in `index-b-books`.

## Endpoints

| Route | Exposed by the gateway | Purpose |
|-------|-----------------------|---------|
| `GET /search`, `/search/filters`, `/books/{id}` | yes, as `/api/...` | Stage 2 front-end contract |
| `GET /ready` | no | readiness: 200 or 503 with the reason (Consul check) |
| `GET /status` | no | liveness |
| `GET /search/cluster/status` | no | worker, design, members, loaded versions, readiness details |
| `GET /search/evidence` | no | CSV of the requests served by this replica |
| `GET /index/snapshots/{shard}/{version}` | no | design A: shard copy held by this replica |

Path translation: the gateway accepts only `GET /api/search`, `/api/search/filters` and
`/api/books/{digits}` and forwards them as `/search`, `/search/filters`, `/books/{id}`.
Everything else answers 404 at the gateway. When no replica can answer, the gateway
answers `503 {"error":"unavailable",...}`.

### Evidence carried by every response

| Header | Meaning |
|--------|---------|
| `X-Request-Id` | id generated by Nginx (`$request_id`), also in the gateway access log |
| `X-Served-By` | worker id of the replica that answered |
| `X-Index-State` | design A: `A:0=v3e1;1=v2e1;...` (version and epoch of every shard used); design B: `B:term@member/partition;...` (member that executed each lookup) |

Each replica also writes, in `EVIDENCE_DIR`:
`<worker>-search-requests.csv` (one row per request: the search column of the
node-by-task matrix) and `<worker>-search-events.csv` (started, ready/not_ready with the
reason, every shard loaded with its source, download time and delay, Consul registration).

## Gateway (`deploy/gateway`)

Supporting infrastructure, separate from the application workers. Two containers on one
computer (`docker compose -f deploy/gateway/docker-compose.yml up -d --build`):

| Container | Role |
|-----------|------|
| `consul` (hashicorp/consul 1.20.1) | registry; runs every replica's readiness check every second |
| `gateway` (nginx 1.27.3 + consul-template 0.39.1) | consul-template renders the ready replicas into the Nginx upstream and reloads Nginx (SIGHUP, graceful) on every change |

- `upstream.ctmpl`: `service "zcj-search"` returns only instances whose check passes.
- `proxy_next_upstream error timeout http_502 http_503` (3 tries, 5 s): a GET that hits a
  replica that just died, or that is not ready yet, is retried on another one.
- `:8081/routing`: effective routing membership (rendered at the same time as the
  upstream); every change is appended to `logs/routing-history.jsonl`.
- `logs/access.jsonl`: one JSON line per request with `request_id`, the backend address
  (`upstream`) and the worker that served it (`served_by`).
- An instance whose check stays critical for 10 minutes is deregistered by Consul; a
  clean stop deregisters at once.

Without Docker: install Consul, consul-template and Nginx from their packages, start
`consul agent -server -bootstrap-expect=1 -ui -client=0.0.0.0 -data-dir=/tmp/consul`, copy
the files of `deploy/gateway` to `/etc/consul-template` and `/etc/nginx`, set
`address = "127.0.0.1:8500"` in `consul-template.hcl` and run
`consul-template -config=/etc/consul-template/consul-template.hcl`.

## Measurement tools (`deploy/search-tool.sh`)

| Tool | What it does | Output |
|------|--------------|--------|
| `GatewayLoad` | open-loop search load at a fixed rate through the gateway (or one replica with `--prefix none`); per request: status, latency, request id, replica, index state and a fingerprint of the answer | `requests.csv`, `timeline.csv` (per second), `summary.csv`: ok/s, mean, p50, p95, p99, max, errors, timeouts, longest gap without a successful answer, requests per replica, queries with different answers across replicas, answers different from `--expected` |
| `RoutingWatch` | polls Consul health and the gateway membership every 100–200 ms | `<run>-routing.csv`: every change with its time and the propagation from the Consul change to the gateway change |

Query equivalence: while the index does not change, every replica must give the same
answer to the same query (`inconsistent_queries = 0`). A quiet baseline run can save the
expected answers (`--write-expected`) and later runs are checked against them (`--expected`).

## Tests

- `SearchClusterUnitTest` (ordinary build): merging of shard pages, Consul registration.
- `SearchClusterTest` (tag `cluster`, ~15 s):
  `./mvnw test -pl search-service -am -Dgroups=cluster -Dtest.excludedGroups=none`
  - design A and design B answer **exactly like the Stage 2 search** over one datamart
    with the same books (9 queries: words, AND, filters, pagination, no match, heavy query;
    plus `/books` and `/search/filters`);
  - design A switches to a new shard version; with the indexer gone, a new replica copies
    every shard from the other replicas; a replica that cannot load a published version
    becomes unready and answers 503;
  - design B becomes unready when no data member holds the index.

## Local rehearsal (one computer: process scaling, not the evaluated deployment)

`deploy/rehearsal-search.sh A|B` (two indexers + two replicas, Zayra's `IndexBenchmark`
measuring freshness **on the search replicas**) and `deploy/rehearsal-gateway.sh A|B`
(gateway, load at 20 req/s for 70 s; a second replica joins at t=10 s, is killed with
`kill -9` at t=30 s and restarted at t=45 s). Laptop: Intel Core Ultra 7 155H, 16 GB,
Windows 11, Java 21, gateway in Docker Desktop. Files in
[`docs/benchmarks/stage3/search-rehearsal`](../benchmarks/stage3/search-rehearsal).

| | Design A | Design B |
|---|---|---|
| Freshness on the replicas (60 books, 20 samples): mean / p95 / max | 155 / 216 / 216 ms | 80 / 162 / 177 ms |
| Requests through the gateway, with one replica killed and restarted | 1400 / 1400 ok, 0 errors | 1400 / 1400 ok, 0 errors |
| Latency mean / p95 / max | 14.0 / 29.7 / 76.2 ms | 11.1 / 14.9 / 336.4 ms |
| Longest gap without a successful answer | 91 ms | 67 ms |
| New replica: start → routed | 3.9 s (JVM, join, download 4 shards) | 3.0 s |
| Killed replica: `kill -9` → out of the routing pool | 0.84 s | 0.94 s |
| Restarted replica: start → ready → routed | 2.4 s → 3.2 s | 1.5 s → 1.7 s |

Consul → gateway propagation was below the 100 ms resolution of `RoutingWatch`. No client
request failed during the kill because Nginx retried the requests sent to the dead replica
on the surviving one (the max latency of design B is that retry). These numbers come from
processes on one laptop; the lab runs on several computers are the ones to report.

## Lab procedure (per design)

1. Gateway computer: `docker compose -f deploy/gateway/docker-compose.yml up -d --build`.
2. Every computer: `deploy/lab/cluster.env` (same file), with `CONSUL_URL` and `GATEWAY_IP`.
3. Indexers: `deploy/lab/indexer.sh <ip>` (Zayra's runbook); search replicas on at least
   two other computers: `deploy/lab/search.sh <ip>`.
4. `deploy/search-tool.sh RoutingWatch --run-id <run> --consul http://<gw>:8500 --gateway-ops http://<gw>:8081`
   during the whole session.
5. Baseline: `GatewayLoad --run-id <design>-base --write-expected .../expected.csv`; then the
   paired scaling runs and fault runs with `--expected`.
6. Collect `data/lab/evidence/*-search-*.csv` from every computer and
   `deploy/gateway/logs/` from the gateway.
