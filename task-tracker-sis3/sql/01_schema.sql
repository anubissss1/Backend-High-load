-- SIS #3: three logically equivalent task datasets for controlled comparisons.
-- Baseline and indexed are unpartitioned; partitioned uses PostgreSQL hash(user_id).
-- A production migration would typically keep only the winning tasks table.
CREATE TABLE IF NOT EXISTS tasks_baseline (
    user_id BIGINT NOT NULL,
    id BIGINT NOT NULL,
    title VARCHAR(160) NOT NULL,
    description TEXT NOT NULL DEFAULT '',
    status VARCHAR(20) NOT NULL CHECK (status IN ('TODO','IN_PROGRESS','DONE')),
    priority SMALLINT NOT NULL DEFAULT 0 CHECK (priority BETWEEN 0 AND 5),
    due_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    version BIGINT NOT NULL DEFAULT 1 CHECK (version > 0),
    PRIMARY KEY (user_id, id)
);
CREATE TABLE IF NOT EXISTS tasks_indexed (LIKE tasks_baseline INCLUDING ALL);
CREATE TABLE IF NOT EXISTS tasks_partitioned (LIKE tasks_baseline INCLUDING DEFAULTS INCLUDING CONSTRAINTS)
 PARTITION BY HASH (user_id);
DO $$
DECLARE i integer;
BEGIN
 FOR i IN 0..15 LOOP
  EXECUTE format('CREATE TABLE IF NOT EXISTS tasks_partitioned_p%s PARTITION OF tasks_partitioned FOR VALUES WITH (MODULUS 16, REMAINDER %s)', i, i);
 END LOOP;
END $$;
-- PK on hash partition table must include partition key (user_id).
ALTER TABLE tasks_partitioned ADD PRIMARY KEY (user_id, id);
-- Prevent accidental partial data reseeding, through a seed metadata table.
CREATE TABLE IF NOT EXISTS seed_info (seed_name TEXT PRIMARY KEY, users_count INTEGER NOT NULL, tasks_per_user INTEGER NOT NULL, populated_at TIMESTAMPTZ DEFAULT NOW());
