# SIS #4 Bottleneck analysis — fill after running

## Environment
- Date/CPU/RAM/OS:
- Kubernetes: kind/minikube/managed; node count:
- PostgreSQL / Redis / Kafka: dev vs managed:
- API replicas / limits:
- k6 execution host:

## Measurements (do NOT invent numbers)
| Run | Replicas | Cache | Target RPS | Achieved RPS | p50 ms | p95 ms | p99 ms | Error % | Dropped iters |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|
| A | 1 | off | 2000 | | | | | | |
| B | 1 | on | 2000 | | | | | | |
| C | 2 | on | 2000 | | | | | | |
| D | 4 | on | 2000 | | | | | | |
| E | HPA 2..8 | on | 2000 | | | | | | |

## Data to collect
- `kubectl top pods -n task-tracker` and `kubectl get hpa -n task-tracker -w` (metrics-server required).
- `kubectl logs -n task-tracker deploy/task-api --tail=100`.
- PostgreSQL `SELECT count(*) FROM task_outbox WHERE published_at IS NULL;` (backlog).
- PostgreSQL `SELECT count(*) FROM task_notifications;` (consumer work).
- Redis cache hits/misses from `curl localhost:8080/metrics` (API-pod-local).
- k6 `results/k6-summary.json`, especially p(99), http_req_failed, dropped_iterations.

## Interpretation checklist
- **App CPU bound**: CPU climbs to saturation; increasing healthy API replicas increases achieved RPS.
- **DB limited**: API scales but RPS plateaus, DB pool waits/timeouts increase; tune SQL, pool, indexes or DB resources.
- **Redis ineffective**: hit ratio low or cache misses dominate; check TTL, key distribution and repeated GET percentage.
- **Kafka downstream limited**: outbox or consumer lag grows; writes may succeed while notifications arrive later.
- **Load generator limited**: dropped iterations rise while API metrics stay low; scale the generator before drawing conclusions.

## Required conclusion
Describe ONE observed bottleneck with evidence, one optimization, and before/after data. An unexecuted load script is not a benchmark result.
