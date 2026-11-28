-- Seed each dataset identically. Defaults: 1,000 users x 200 tasks = 200k rows per table.
-- Override in psql with: -v users=10000 -v per_user=100
\if :{?users}
\else
\set users 1000
\endif
\if :{?per_user}
\else
\set per_user 200
\endif
-- One transaction makes seeding fail atomically. First run schema before this script.
BEGIN;
TRUNCATE TABLE tasks_baseline, tasks_indexed, tasks_partitioned;
TRUNCATE TABLE seed_info;
INSERT INTO tasks_baseline (user_id,id,title,description,status,priority,due_at,created_at,updated_at,version)
SELECT u, ((u-1)*:per_user + t),
       'Task ' || t || ' for user ' || u,
       repeat('x', 80),
       CASE WHEN t%5=0 THEN 'DONE' WHEN t%3=0 THEN 'IN_PROGRESS' ELSE 'TODO' END,
       t%6,
       timestamptz '2027-01-01 00:00:00+00' + (t%180)*interval '1 day',
       timestamptz '2026-01-01 00:00:00+00',
       timestamptz '2026-01-01 00:00:00+00', 1
FROM generate_series(1,:users) u CROSS JOIN generate_series(1,:per_user) t;
INSERT INTO tasks_indexed SELECT * FROM tasks_baseline;
INSERT INTO tasks_partitioned SELECT * FROM tasks_baseline;
INSERT INTO seed_info (seed_name,users_count,tasks_per_user) VALUES ('all',:users,:per_user);
COMMIT;
VACUUM (ANALYZE) tasks_baseline;
VACUUM (ANALYZE) tasks_indexed;
VACUUM (ANALYZE) tasks_partitioned;
