-- Run AFTER baseline measurements, BEFORE indexed and partitioned measurements.
-- Partial composite indexes match the most common user+status+deadline list query.
-- Status DONE excluded only if querying TODO/IN_PROGRESS; here we use a full index
-- because benchmark supports any of the three statuses.
CREATE INDEX IF NOT EXISTS idx_tasks_indexed_user_status_due_id
 ON tasks_indexed (user_id, status, due_at, id);
CREATE INDEX IF NOT EXISTS idx_tasks_partitioned_user_status_due_id
 ON tasks_partitioned (user_id, status, due_at, id);
ANALYZE tasks_indexed;
ANALYZE tasks_partitioned;
