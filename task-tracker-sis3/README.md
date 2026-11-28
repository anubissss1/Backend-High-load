# SIS #3 — Database Tuning | T3 To-Do / Task Tracker API

**Course:** Backend High-Load · **System:** Java 21 Task Tracker (SIS #2) · **Database:** PostgreSQL 17 · **Connection pool:** HikariCP

> **Benchmark integrity:** No latency measurements have been invented. Running the commands below produces real `EXPLAIN ANALYZE` reports and p50/p95/p99 measurements on your own machine. The 2,000 RPS and p99 < 100 ms numbers are **SIS #1 targets**, not verified claims.

## 1. Requirements and design scope

| Requirement | Value / implementation |
|---|---|
| Product | Per-user tasks: create, read, update, delete, status, deadline, filter |
| Users (product target) | 1,000,000 |
| Workload target | 2,000 RPS: 1,600 reads/sec, 400 writes/sec |
| End-to-end target | p99 < 100 ms |
| Database | PostgreSQL, composite `(user_id,id)` primary key |
| Tuning | Composite B-tree index, 16 hash partitions, optional streaming read replica, JDBC pool |
| Measurements | Database-only JDBC p50/p95/p99 and achieved RPS; read/write separately |
| Demo dataset by default | 1,000 users × 200 tasks = 200,000 tasks **per variant** (600,000 rows total) |

The default small dataset is for convenient laptop experiments, **not a realistic 1-million-user proof**. For larger runs: `USERS=10000 PER_USER=100 ./scripts/setup.sh` (1M rows *per variant*, ~3M total), or adjust further depending on disk/RAM. The same deterministic task rows are inserted into each variant.

## 2. Architecture

```mermaid
flowchart LR
  C[Mobile / Web clients] --> A[gRPC / REST Task Service SIS #2]
  A --> H[HikariCP bounded connection pool]
  H -->|write + consistent read| P[(PostgreSQL primary)]
  P -->|WAL streaming replication| R[(Read replica)]
  H -. read with acceptable staleness .-> R
  P --> IDX[Composite B-tree indexes]
  P --> PART[Hash partitions on user_id]
```

- `docker compose up` runs a **single primary** by default. The replica is optional (`scripts/enable_replica.sh`) and not required for the before/after benchmark.
- The JDBC load generator runs directly against PostgreSQL. This *does not* replace or measure the gRPC/REST transport benchmark from SIS #2.
- `TaskServer` from SIS #2 still uses an in-memory `TaskStore`; switching its storage interface to JDBC requires a separate integration change and is **not represented as already complete**.

### Request path and partition pruning

```mermaid
flowchart TD
  GET[GET /tasks?status=TODO&due_before=...] --> U[Resolve authenticated user_id]
  U --> POOL[Acquire JDBC connection]
  POOL --> BASE[Baseline PK user_id,id: filter + sort]
  POOL --> INDEX[Indexed: index user_id,status,due_at,id]
  POOL --> HASH[Partitioned: prune to user hash partition]
  INDEX --> PAGE[Read first 25 matching tasks]
  HASH --> PAGE
  BASE --> SORT[Sort matching user rows] --> PAGE
  PAGE --> RETURN[Response]
```

More diagrams: [`docs/architecture.mmd`](docs/architecture.mmd), [`docs/query-path.mmd`](docs/query-path.mmd), [`docs/replication.mmd`](docs/replication.mmd). GitHub renders Mermaid blocks in this README.

## 3. Schema and index choices

All three benchmark tables contain exactly the same logical task schema:

```sql
CREATE TABLE tasks_baseline (
  user_id BIGINT NOT NULL,
  id BIGINT NOT NULL,
  title VARCHAR(160) NOT NULL,
  description TEXT NOT NULL DEFAULT '',
  status VARCHAR(20) NOT NULL
    CHECK (status IN ('TODO','IN_PROGRESS','DONE')),
  priority SMALLINT NOT NULL CHECK (priority BETWEEN 0 AND 5),
  due_at TIMESTAMPTZ,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  version BIGINT NOT NULL DEFAULT 1,
  PRIMARY KEY (user_id,id)
);
```

The SQL files include exact column definitions and default constraints, including a priority default. **Tenant isolation:** every read/update query filters `user_id`; in production, `user_id` must come from validated JWT claims, not an untrusted header. Use Row-Level Security where appropriate for additional isolation.

**Common list query:**

```sql
SELECT id,title,status,due_at
FROM tasks_indexed
WHERE user_id = $1
  AND status = $2
  AND due_at < $3
ORDER BY due_at, id
LIMIT 25;
```

**Baseline:** primary key `(user_id, id)`; searches by user then filters status/deadline, potentially sorting matches. It is intentionally **not** a no-index straw man.

**Optimized index:**

```sql
CREATE INDEX idx_tasks_indexed_user_status_due_id
ON tasks_indexed (user_id,status,due_at,id);
```

Why this order? Equality conditions on `user_id` and `status` come first; the range condition on `due_at` follows; `id` stabilizes ordering. The index can avoid expensive filtering and sorts for this query shape. Indexes use disk and make inserts/deletes more expensive, so no universal performance gain is promised.

**Partitioned table:** 16 PostgreSQL `PARTITION BY HASH (user_id)` partitions, each with local indexes derived from parent index definitions. Queries restricting `user_id` prune to one partition; unscoped global queries can touch **all 16**. Hash partitioning is chosen over monthly deadline partitioning because ownership-scoped queries dominate and deadline can be NULL or modified. An index can still be necessary inside each partition. **No automatic cross-partition global uniqueness is assumed**; `(user_id,id)` is the primary key.

**Trade-off:** hash partitioning helps management and sometimes smaller index working sets, but may not improve a selective single-user lookup compared with a well-indexed unpartitioned table; too many partitions can increase overhead.

## 4. Prerequisites

- Docker Engine / Docker Desktop with Docker Compose v2
- JDK **21**
- Apache Maven **3.9+**
- ~2 GB free disk space for a small run; more for larger workloads

Use separate terminals for the following commands. **This is a local educational configuration** with example passwords, plaintext database connections, and localhost-only port forwarding. Do not deploy it publicly.

### Quick start (full before/after experiment)

```bash
./scripts/run_all.sh
```

The script: drops old benchmark tables, starts PostgreSQL 17, creates baseline/indexed/partitioned tables, inserts **identical** data, runs baseline **without composite index**, creates indexes, runs indexed and partitioned load, and saves plans and statistics.

```text
results/benchmarks.csv       ← real p50/p95/p99, achieved RPS, errors
results/explain.txt          ← EXPLAIN ANALYZE with BUFFERS
results/diagnostics.txt      ← relation sizes, indexes, row counts, server config
```

**Change the dataset or concurrency without editing source code:**

```bash
USERS=10000 PER_USER=100 DURATION=30 THREADS=24 RPS=2000 WARMUP=8 ./scripts/run_all.sh
```

Do not claim the result meets 2,000 RPS unless `achieved_rps`, errors and latency actually support the claim. The generator is **open-loop scheduled at a target arrival rate**; its local scheduling, connections, and client CPU can themselves limit the achievable rate. It reports achieved throughput and separately read/write latency. For a credible report, run at least **3 repetitions**, test multiple rates (e.g., 500, 1,000, 2,000 RPS), and note run-to-run variability. Different runs can be influenced by warming, write amplification, and auto-vacuum.

### Manual commands

```bash
./scripts/setup.sh
mvn -q -DskipTests compile
mvn -q exec:java -Dexec.args="baseline 20 16 2000 5"
# Enable the composite indexes (after baseline timing)
docker compose exec -T postgres psql -U tracker -d tasktracker -f /dev/stdin < sql/03_indexes.sql
mvn -q exec:java -Dexec.args="indexed 20 16 2000 5"
mvn -q exec:java -Dexec.args="partitioned 20 16 2000 5"
docker compose exec -T postgres psql -U tracker -d tasktracker -f /dev/stdin < sql/04_explain.sql
```

`DB_URL` (JDBC URL), `DB_USER`, `DB_PASSWORD` are configurable environment variables. Defaults point to local PostgreSQL at `localhost:5432`.

## 5. Workload generator and measured metrics

Java class: `src/main/java/com/example/tasktracker/sis3/BenchmarkMain.java`.

- **80% `SELECT`**: filter by `user_id`, `status=TODO`, `due_at`, ordered by `(due_at,id)` with `LIMIT 25`.
- **20% `UPDATE`**: modifies priority and increments version of a task selected uniformly among seeded users/tasks. This is a *database throughput workload*, not optimistic concurrency verification: the benchmark intentionally does not supply an expected version. SIS #2 handles its own version checks.
- Connection pool: `HikariCP`, upper bound `min(threads,32)`. Connections are acquired **per worker**, reused, and bounded. Saturation can queue workers; pool size should reflect DB CPU, transactions and connection budget, not be equal to the number of users.
- Per-statement timeout: 2 seconds; connection acquisition timeout: 1.5 seconds. The latency measurement is SQL execution at JDBC level, **not end-to-end API p99**.
- Open-loop arrival schedule; warmup interval excluded from results. Records operation latency in nanoseconds, computes p50/p95/p99 by nearest rank, reports errors and achieved RPS.
- Outputs contain separate read and write rows for each variant. Aggregate p99 is **not** silently substituted for end-to-end p99.

### Interpretation template — fill using actual measurements

| Configuration | Read p95 (ms) | Read p99 (ms) | Write p95 (ms) | Write p99 (ms) | Achieved RPS | Errors |
|---|---:|---:|---:|---:|---:|---:|
| Baseline | *run required* | *run required* | *run required* | *run required* | *run required* | *run required* |
| Composite index | *run required* | *run required* | *run required* | *run required* | *run required* | *run required* |
| Hash-partitioned + index | *run required* | *run required* | *run required* | *run required* | *run required* | *run required* |

Gain per metric: `gain_% = (baseline_ms - after_ms) / baseline_ms × 100`. Negative means **regression** (no gain). Also report errors, achieved RPS, and increased storage costs. Because baseline, indexed and partitioned tests run sequentially, order-dependent cache effects may bias results; rerun in alternating order after reseeding or ensure equivalent warm caches, and describe the limitation.

## 6. EXPLAIN ANALYZE — what to look for

Use `sql/04_explain.sql`, which runs **actual SELECTs** with `EXPLAIN (ANALYZE, BUFFERS, VERBOSE, SETTINGS)` on each variant.

| Plan field | How to interpret |
|---|---|
| `actual time` | Observed execution time for the query stage, not client/network latency |
| `Index Scan` | PostgreSQL is using a B-tree path; verify which index |
| `Sort` | Might indicate avoidable work for filter + ORDER BY |
| `Rows Removed by Filter` | Rows read but rejected by remaining predicates |
| `Buffers: shared hit/read` | Memory-buffer activity vs PostgreSQL shared-buffer reads |
| `Partitions` / child plan | Check pruning in `WHERE user_id=...` |
| `Planning Time` | Plan overhead can grow with many partitions |
| `Execution Time` | Query engine time; compare identical queries and scale |

There is also a counterexample in the script: `SELECT count(*) FROM tasks_partitioned WHERE status='TODO'` does **not** restrict `user_id`, so it can touch every partition.

## 7. Read replicas: how and why

The optional replica uses PostgreSQL physical streaming replication: after committing a transaction on the primary, WAL changes are shipped to the replica. This can improve read scaling if traffic and data freshness permit it, but **does not make primary writes faster** and is **not strong consistency by default**.

```mermaid
sequenceDiagram
    participant Client
    participant API
    participant Primary
    participant Replica
    Client->>API: UpdateTask (expected version)
    API->>Primary: UPDATE + COMMIT
    Primary-->>API: Success
    Primary-->>Replica: WAL streaming (async)
    API-->>Client: Updated
    Client->>API: GetTask immediately
    alt Must see just-written state
        API->>Primary: SELECT
    else Stale data acceptable
        API->>Replica: SELECT, possible lag
    end
    API-->>Client: Task data
```

**Run replica (optional):**

```bash
./scripts/setup.sh
./scripts/enable_replica.sh
./scripts/check_replica.sh
# Replica read-only endpoint: localhost:5433
```

`check_replica.sh` prints primary `pg_stat_replication` and the standby's `pg_is_in_recovery()`. A large or undefined replay age is not by itself a reliable measurement of replication lag when the database is idle. Inspect WAL receive/replay positions for deeper diagnosis.

The default Java benchmark uses the primary. To explicitly benchmark replica **read-only** operations, a separate read-only runner or mode would be needed: do **not** point the mixed read/write benchmark at port 5433, because UPDATE fails. The replica is a documented, startable topology and inspection example—not a measured replica gain in the provided benchmark.

Production: authenticated TLS connections, secret management, WAL retention/slots strategy, monitoring replay lag, and failover orchestration (e.g., managed PostgreSQL/Patroni). Never route a read-your-writes operation to an asynchronous replica unless required replay position has been confirmed.

## 8. Failure modes and mitigations

| Failure | Effect | Mitigation |
|---|---|---|
| Index absent / wrong order | Sorts and extra page reads | Query-based B-tree index, EXPLAIN validation |
| Too many indexes | Increased write latency and disk usage | Keep only workload-justified indexes |
| Pool exhausted | Waiting / connection failures | Bound active pool, tune worker count and timeouts |
| Too many DB connections | Context switching, OOM risk | HikariCP, consider PgBouncer in production |
| Replica lag | Stale task status / version | Route consistency-sensitive reads to primary |
| Primary down | Writes unavailable | Backups, failover plan, retry with idempotency |
| Hot user / skew | One hash partition becomes hot | Monitor tenant skew; use sharding if needed |
| Large UPDATE churn | Dead tuples / table bloat | Autovacuum, vacuum monitoring, appropriate fillfactor |
| Concurrent update | Lost write if no version predicate | SIS #2 optimistic `WHERE version=?` or equivalent |
| Disk/WAL full | Write failures, replica issues | Storage alerts, retention and WAL monitoring |

## 9. Capacity and scaling assumptions

At 2,000 RPS with 80/20 mix: **1,600 read/sec**, **400 write/sec**. Per day if sustained 24 hours: `172.8 million requests/day`, including `138.24 million reads/day` and `34.56 million writes/day`. These are traffic calculations, **not** claims of task growth; updates do not necessarily add rows.

Illustrative storage scenario: 1 million users × 100 tasks = **100 million task rows**. At an *assumed* 300–600 bytes on disk per row before indexes, this is **30–60 GB** of raw task-row data, plus indexes, MVCC bloat, WAL, replicas and backups. This estimate is assumption-driven; measure table and index sizes with `pg_total_relation_size` on real data instead of using this as a guaranteed bound.

Hash partitions **do not** distribute traffic across physical servers: all 16 partitions here remain on the **same PostgreSQL primary**. Actual horizontal DB scaling requires separate shards/instances with routing. Replicas scale eligible reads, but write throughput stays primary-bound.

## 10. Limitations, integrity, and submission checklist

- [x] SQL schema and owner-aware PK
- [x] Baseline vs composite index vs partitioning experiments
- [x] `EXPLAIN (ANALYZE, BUFFERS)` scripts
- [x] 16 hash partitions on `user_id`
- [x] Optional streaming read replica and lag inspection
- [x] Java 21 HikariCP pooled JDBC benchmark
- [x] GitHub Mermaid diagrams
- [ ] **Run Docker/PostgreSQL/Maven locally and confirm project compiles**
- [ ] **Commit actual results CSV and EXPLAIN output**
- [ ] **Repeat trials, compare p95/p99 and explain all gains/regressions**
- [ ] **Check whether p99 < 100 ms at achieved 2,000 RPS for full API (requires API-level test)**

**Suggested oral-defense explanation:** “I first established a baseline using the `(user_id,id)` primary key. I added a composite index to optimize user, status, and deadline filters with stable ordering. Then I tested hash partitioning by user ID to enable partition pruning. I used PostgreSQL `EXPLAIN ANALYZE` to explain the query-plan changes and a Java/JDBC benchmark with HikariCP to collect real p95/p99 at a target of 2,000 RPS. An asynchronous read replica is an optional scaling path, with the consistency trade-off that replica reads may be stale.”
