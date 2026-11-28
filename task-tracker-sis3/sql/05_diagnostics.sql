-- Confirm size, index definitions, row counts, and server configuration.
SELECT relname, pg_size_pretty(pg_total_relation_size(oid)) AS total_size
 FROM pg_class WHERE relname IN ('tasks_baseline','tasks_indexed','tasks_partitioned') ORDER BY relname;
SELECT tablename,indexname,indexdef FROM pg_indexes
 WHERE tablename LIKE 'tasks_%' ORDER BY tablename,indexname;
SELECT 'baseline' AS variant,count(*) AS rows FROM tasks_baseline
UNION ALL SELECT 'indexed',count(*) FROM tasks_indexed
UNION ALL SELECT 'partitioned',count(*) FROM tasks_partitioned;
SELECT name,setting,unit FROM pg_settings WHERE name IN ('max_connections','shared_buffers','effective_cache_size','track_io_timing');
