# SIS #4 — Scale-out and Resilience | T3 To-Do / Task Tracker API

Java 21 • REST/JSON (8080) + gRPC/HTTP-2 (9090) • PostgreSQL • Redis • Kafka • Kubernetes HPA • k6

Continues SIS #1 (1M users; ~2,000 RPS: 80% reads; p99 < 100 ms), SIS #2 (gRPC plus REST interface), and SIS #3 (PostgreSQL indexing and pool).

**Scope:** functional demo / reproducible exercise. Actual 2,000 RPS or p99 < 100 ms **not claimed** until measured. The demo uses a single PostgreSQL, Redis, and Kafka instance; do not mistake it for production HA. `X-User-Id` is a demo-only header, NOT authentication.

## Architecture

```mermaid
flowchart LR
  Client[Client REST or gRPC] --> LB[Kubernetes Service]
  LB --> API[Stateless Java APIs - HPA 2..8]
  API --> Redis[(Redis TTL 10s)]
  API --> DB[(PostgreSQL shared state)]
  DB --> Outbox[(Transactional outbox)]
  API --> Publisher[Outbox polling publisher]
  Publisher --> Kafka[(Kafka task-events)]
  Kafka --> Worker[Independent worker]
  Worker --> DB
  HPA[HPA + metrics-server] --> API
```

More diagrams: [request sequence](docs/write-path.mmd) • [autoscaling](docs/hpa.mmd) • [architecture](docs/architecture.mmd).

## Implemented capabilities

| Requirement | Implementation | Relevant file |
|---|---|---|
| Redis cache | cache-aside for GET by ID; 10s TTL; update/delete invalidate; DB fallback | `core/RedisTaskCache.java` |
| Circuit breaker | opens after 3 Redis errors; 5s cooldown | `core/CircuitBreaker.java` |
| Async Kafka | task created/updated/deleted notifications; key by task ID | `events/*` |
| Durable event handoff | PostgreSQL transactional outbox; `FOR UPDATE SKIP LOCKED` publisher | `JdbcTaskStore`, `OutboxPublisher` |
| Duplicate protection | user-scoped create idempotency; consumer `processed_events` | `JdbcTaskStore`, `TaskEventWorker` |
| Database pooling | HikariCP pool of 10 per API pod | `api/TaskServer.java` |
| Scale-out | one shared PostgreSQL; multiple API pods | `k8s/02-app.yaml` |
| HPA | CPU-based 60%, 2–8 API replicas | `k8s/03-hpa.yaml` |
| Load test | k6 100→500→1,000→2,000 arrival RPS, 80/20 reads/writes | `load/k6.js` |
| Bottleneck writeup | template includes measured p50/p95/p99, errors, drop rates and evidence | `docs/BOTTLENECK_REPORT.md` |

### Read and write flows

```mermaid
sequenceDiagram
  participant C as Client
  participant A as API
  participant R as Redis
  participant P as PostgreSQL
  participant K as Kafka
  participant W as Worker
  C->>A: GET /tasks/id
  A->>R: GET cached task
  alt hit
    R-->>A: Task
  else miss / Redis down
    A->>P: SELECT user-owned task
    P-->>A: Task
    A-->>R: SETEX 10s (best effort)
  end
  A-->>C: 200 Task
  C->>A: POST /tasks + Idempotency-Key
  A->>P: Commit task, key and outbox atomically
  P-->>A: Task
  A-->>C: 201
  Note over P,K: Background publisher
  P->>K: task event
  K->>W: at-least-once event
  W->>P: insert notification if eventId new
```

## Run locally (Docker Compose)

Requirements: Java 21, Maven 3.9+, Docker with Compose v2, and optional k6 for load tests.

```bash
docker compose up --build -d
docker compose ps
curl -i http://localhost:8080/health/ready
curl -i -H 'X-User-Id: alice' -H 'Idempotency-Key: demo-1' \
  -H 'Content-Type: application/json' \
  -d '{"title":"Study Java","description":"SIS 4","status":"TODO","priority":2,"dueAt":""}' \
  http://localhost:8080/api/v1/tasks
curl -i -H 'X-User-Id: alice' http://localhost:8080/api/v1/tasks
```

Kafka publisher runs in the API process after each database transaction; worker is a separate service. To inspect notifications:

```bash
docker compose exec postgres psql -U tasks -d tasks -c 'SELECT * FROM task_notifications ORDER BY event_id DESC LIMIT 5;'
docker compose exec postgres psql -U tasks -d tasks -c 'SELECT count(*) FROM task_outbox WHERE published_at IS NULL;'
```

Watch resilience: `docker compose stop redis`; GET still works (DB fallback). Restart with `docker compose start redis`. For Kafka outage, writes still commit with outbox rows and events should catch up when Kafka returns. Verify with SQL, not assumptions.

## Kubernetes demonstration (kind)

Prerequisites: `kind`, Docker, `kubectl`, Maven; **metrics-server must be installed** for CPU-driven HPA. On kind, metrics-server often requires a cluster-specific setup. See Kubernetes docs below. Requires enough CPU/RAM for API + PostgreSQL + Redis + Kafka.

```bash
./scripts/deploy_kind.sh
# in another terminal
kubectl get pods,hpa -n task-tracker
kubectl top pods -n task-tracker  # depends on metrics-server
```

Script builds image locally, loads it into kind, deploys dev dependencies, API/worker and HPA, and starts port-forward 8080. In other Kubernetes environments, push the image to a registry and adjust `image`/`imagePullPolicy` accordingly. Do not commit real passwords. Single-replica dev PostgreSQL/Kafka/Redis have no persistent volumes and are **not production-ready**.

### HPA explanation

CPU utilization is calculated relative to each container's CPU **request**; this manifest requests 250m CPU per API pod and targets 60% usage, with minimum 2 and maximum 8 replicas. Metrics Server provides `metrics.k8s.io` CPU data; without it, HPA will not scale. Replicas share PostgreSQL and Redis. HPA does not scale DB/Kafka. See [Kubernetes HPA](https://kubernetes.io/docs/concepts/workloads/autoscaling/horizontal-pod-autoscale/).

## Load testing and submission

From a host where `k6` can reach API port 8080:

```bash
mkdir -p results
MODE=mixed BASE_URL=http://localhost:8080 ./scripts/run_load.sh
# Compare cache disabled/enabled: set CACHE_ENABLED=false/true and restart API
# Inspect HPA: kubectl get hpa -n task-tracker -w
```

**Important**: Test uses one seeded hot GET task, so cache hit ratio is artificially high; a realistic evaluation should add uniform/Zipf-distributed task IDs and a larger dataset. `ramping-arrival-rate` attempts requested arrivals, but `dropped_iterations` proves whether the generator sustained them. A 2,000 target alone does not prove 2,000 achieved. Traffic is REST, not gRPC. Run on a separate host if generator and cluster compete for CPU.

Fill in [docs/BOTTLENECK_REPORT.md](docs/BOTTLENECK_REPORT.md) with real p50/p95/p99, errors, achieved RPS, cache hit ratio, API CPU/HPA replica count, DB connections and pending outbox rows. Collect at **1, 2, 4 and HPA 2..8 pods** for a fair scale-out comparison. The supplied report is a template, not fabricated measurements.

### Failure modes / trade-offs

- **Redis down:** circuit breaker opens, DB fallback; p99 may increase and DB becomes bottleneck. Cache is eventually consistent, with 10s TTL and a narrow concurrent fill/invalidate race.
- **Kafka down:** SQL task writes still succeed; outbox backlog grows; notifications delayed. Publisher retries and may duplicate messages; DB consumer dedup gives idempotent side effects.
- **API pod down:** Service routes to healthy ready pods; client retries need stable keys; HPA replacement isn't instant.
- **PostgreSQL down:** readiness fails and CRUD cannot succeed; need HA PostgreSQL/restore strategy for production.
- **Worker down:** topic lag increases; no request-level failure; worker resumes on recovery.
- **Misconfigured HPA:** missing metrics-server / CPU requests => no scaling; even healthy HPA doesn't remove database bottleneck.
- **Backpressure:** Kafka producer has finite send timeouts, outbox publisher is bounded at 50 events per poll; backlog is visible rather than silently discarded. Publisher holds DB transaction during Kafka ack (simple demo, **not** efficient at high throughput).

**Security limits:** `X-User-Id` is not verified. Replace with JWT authentication / authorization, transport TLS, secrets management and network policies before real deployment. Restrict `/metrics` and administrative access.

**Known limitations:** not integrated with SIS #3's hash partitions or read replica; uses an ordinary indexed PostgreSQL table to focus on SIS #4. Optimizations like outbox claim leases, dead-letter queues, monitoring dashboards, Kafka partition scaling and persistent HA dependencies remain future work.

## Quality checks

```bash
mvn clean test
mvn package
docker compose config
kubectl apply --dry-run=client -f k8s/00-config.yaml
```

Unit tests cover original SIS #2 invariants plus circuit breaker. JDBC/Kafka/Redis integration requires live dependencies and is not validated by unit tests alone.

## External references

- [Kubernetes HPA documentation](https://kubernetes.io/docs/concepts/workloads/autoscaling/horizontal-pod-autoscale/)
- [Metrics Server](https://kubernetes-sigs.github.io/metrics-server/)
- [Kafka producer configuration](https://kafka.apache.org/39/configuration/producer-configs/)
- [Kafka delivery semantics](https://kafka.apache.org/44/design/design/)

For oral defense, see [20 concise questions](docs/DEFENSE_QA.md).
