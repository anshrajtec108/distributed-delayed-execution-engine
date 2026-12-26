CREATE EXTENSION IF NOT EXISTS "pgcrypto";

CREATE TABLE IF NOT EXISTS tasks (
  id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  idempotency_key VARCHAR(255) UNIQUE,
  task_type VARCHAR(100) NOT NULL,
  payload JSONB NOT NULL DEFAULT '{}'::jsonb,
  callback_url TEXT,
  status VARCHAR(32) NOT NULL DEFAULT 'SCHEDULED'
    CHECK (status IN (
      'PENDING',
      'SCHEDULED',
      'PROCESSING',
      'COMPLETED',
      'FAILED',
      'RETRYING',
      'CANCELLED',
      'DEAD_LETTER'
    )),
  execute_at TIMESTAMPTZ NOT NULL,
  retry_count INT NOT NULL DEFAULT 0,
  max_retries INT NOT NULL DEFAULT 3,
  locked_by VARCHAR(100),
  locked_until TIMESTAMPTZ,
  last_error TEXT,
  last_executed_at TIMESTAMPTZ,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Partial index: fast lookup ONLY for tasks waiting to execute
CREATE INDEX IF NOT EXISTS idx_tasks_due
  ON tasks (execute_at)
  WHERE status IN ('SCHEDULED', 'RETRYING');

-- Partial index: fast recovery of crashed workers whose lease expired
CREATE INDEX IF NOT EXISTS idx_tasks_stale_locks
  ON tasks (locked_until)
  WHERE status = 'PROCESSING';