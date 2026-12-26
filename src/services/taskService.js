import { pool } from '../config/db.js';
import { z } from 'zod';

const createTaskSchema = z.object({
  taskType: z.string().uuid(),
  payload: z.any().optional(),
  executeAt: z.date().optional(),
});

export async function createTask({
  taskType,
  payload,
  executeAt,
  callbackUrl,
  maxRetries,
  idempotencyKey,
}) {
  const insertQuery = `
    INSERT INTO tasks (
      task_type,
      payload,
      execute_at,
      callback_url,
      max_retries,
      idempotency_key,
      status
    )
    VALUES ($1, $2::jsonb, $3, $4, $5, $6, 'SCHEDULED')
    ON CONFLICT (idempotency_key) DO NOTHING
    RETURNING *;
  `;

  const values = [
    taskType,
    JSON.stringify(payload ?? {}),
    executeAt,
    callbackUrl ?? null,
    maxRetries ?? 3,
    idempotencyKey ?? null,
  ];

  const { rows } = await pool.query(insertQuery, values);

  // New task created
  if (rows.length > 0) {
    return { task: rows[0], created: true };
  }

  // Conflict occurred: fetch and return the existing task for this idempotency key
  const existing = await pool.query(
    'SELECT * FROM tasks WHERE idempotency_key = $1;',
    [idempotencyKey]
  );

  return { task: existing.rows[0], created: false };
}


export async function getTaskById(id) {
  const { rows } = await pool.query('SELECT * FROM tasks WHERE id = $1;', [id]);
  return rows[0] || null;
}

export async function listTasks({ status, limit = 20, offset = 0 }) {
  const values = [];
  let whereClause = '';

  if (status) {
    values.push(status);
    whereClause = `WHERE status = $${values.length}`;
  }

  values.push(limit, offset);
  const query = `
    SELECT * FROM tasks
    ${whereClause}
    ORDER BY created_at DESC
    LIMIT $${values.length - 1} OFFSET $${values.length};
  `;

  const { rows } = await pool.query(query, values);
  return rows;
}

export async function cancelTask(id) {
  const query = `
    UPDATE tasks
    SET status = 'CANCELLED', updated_at = NOW()
    WHERE id = $1
      AND status IN ('PENDING', 'SCHEDULED', 'RETRYING')
    RETURNING *;
  `;
  const { rows } = await pool.query(query, [id]);
  if (rows.length > 0) {
    return { task: rows[0], cancelled: true };
  }

  // Distinguish 404 (not found) vs 409 (already processing/completed/cancelled)
  const existing = await getTaskById(id);
  return { task: existing, cancelled: false };
}

export async function retryTask(id) {
  const query = `
    UPDATE tasks
    SET status = 'SCHEDULED',
        execute_at = NOW(),
        retry_count = 0,
        last_error = NULL,
        locked_by = NULL,
        locked_until = NULL,
        updated_at = NOW()
    WHERE id = $1
      AND status IN ('FAILED', 'DEAD_LETTER')
    RETURNING *;
  `;
  const { rows } = await pool.query(query, [id]);
  if (rows.length > 0) {
    return { task: rows[0], retried: true };
  }

  const existing = await getTaskById(id);
  return { task: existing, retried: false };
}