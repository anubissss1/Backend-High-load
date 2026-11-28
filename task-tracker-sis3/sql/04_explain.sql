-- psql outputs representative query plans and buffer accesses.
-- EXPLAIN ANALYZE actually executes queries: only SELECT here to avoid side effects.
\pset pager off
\echo === BASELINE / filter by owner + status + due ===
EXPLAIN (ANALYZE, BUFFERS, VERBOSE, SETTINGS)
SELECT id,title,status,due_at FROM tasks_baseline
 WHERE user_id=500 AND status='TODO' AND due_at < timestamptz '2027-06-01 00:00:00+00'
 ORDER BY due_at,id LIMIT 25;
\echo === INDEXED / same query ===
EXPLAIN (ANALYZE, BUFFERS, VERBOSE, SETTINGS)
SELECT id,title,status,due_at FROM tasks_indexed
 WHERE user_id=500 AND status='TODO' AND due_at < timestamptz '2027-06-01 00:00:00+00'
 ORDER BY due_at,id LIMIT 25;
\echo === PARTITIONED / same query ===
EXPLAIN (ANALYZE, BUFFERS, VERBOSE, SETTINGS)
SELECT id,title,status,due_at FROM tasks_partitioned
 WHERE user_id=500 AND status='TODO' AND due_at < timestamptz '2027-06-01 00:00:00+00'
 ORDER BY due_at,id LIMIT 25;
\echo === PARTITION PRUNING: expect a single hash partition ===
EXPLAIN (ANALYZE, BUFFERS)
SELECT count(*) FROM tasks_partitioned WHERE user_id=500;
\echo === GLOBAL QUERY COUNTEREXAMPLE: all partitions searched ===
EXPLAIN (ANALYZE, BUFFERS)
SELECT count(*) FROM tasks_partitioned WHERE status='TODO';
