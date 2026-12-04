CREATE TABLE IF NOT EXISTS tasks (
 id UUID PRIMARY KEY,
 user_id TEXT NOT NULL,
 title VARCHAR(255) NOT NULL,
 description TEXT NOT NULL DEFAULT '',
 status VARCHAR(20) NOT NULL CHECK(status IN ('TODO','IN_PROGRESS','DONE')),
 priority INT NOT NULL CHECK(priority BETWEEN 0 AND 5),
 due_at TIMESTAMPTZ,
 created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
 updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
 version BIGINT NOT NULL DEFAULT 1
);
CREATE INDEX IF NOT EXISTS idx_tasks_user_status_id ON tasks(user_id,status,id);
CREATE INDEX IF NOT EXISTS idx_tasks_user_due_id ON tasks(user_id,due_at,id);
CREATE TABLE IF NOT EXISTS idempotency_keys (
 user_id TEXT NOT NULL, idem_key TEXT NOT NULL,
 fingerprint TEXT NOT NULL, task_id UUID NOT NULL,
 PRIMARY KEY(user_id,idem_key)
);
CREATE TABLE IF NOT EXISTS task_outbox (
 event_id BIGSERIAL PRIMARY KEY,
 task_id UUID NOT NULL, user_id TEXT NOT NULL,
 event_type TEXT NOT NULL,
 created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
 published_at TIMESTAMPTZ
);
CREATE INDEX IF NOT EXISTS idx_outbox_pending ON task_outbox(event_id) WHERE published_at IS NULL;
CREATE TABLE IF NOT EXISTS processed_events(event_id BIGINT PRIMARY KEY, processed_at TIMESTAMPTZ NOT NULL DEFAULT now());
CREATE TABLE IF NOT EXISTS task_notifications (
 event_id BIGINT PRIMARY KEY REFERENCES processed_events(event_id),
 user_id TEXT NOT NULL,
 message TEXT NOT NULL,
 created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
