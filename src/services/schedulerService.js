import { pool } from '../config/db.js';
import { logger } from '../config/logger.js';
import { executeTaskHandler } from '../handlers/taskHandlers.js';

const WORKER_ID = `poller-${process.pid}`;
const LEASE_SECONDS = 30;
const BATCH_SIZE = 10;

/**
 * Function: claimDueTasks
 * Parameters: none (uses BATCH_SIZE, WORKER_ID, LEASE_SECONDS)
 * Use case: Atomically grabs up to 10 due tasks inside a single transaction
 *           using FOR UPDATE SKIP LOCKED so multiple workers never run the same task.
 */
export async function claimDueTasks() {
  const client = await pool.connect();
  try {
    await client.query('BEGIN');

    const query = `
      WITH due_tasks AS (
        SELECT id
        FROM tasks
        WHERE status IN ('SCHEDULED', 'RETRYING')
          AND execute_at <= NOW()
        ORDER BY execute_at ASC
        LIMIT $1
        FOR UPDATE SKIP LOCKED
      )
      UPDATE tasks t
      SET status = 'PROCESSING',
          locked_by = $2,
          locked_until = NOW() + ($3 || ' seconds')::interval,
          updated_at = NOW()
      FROM due_tasks
      WHERE t.id = due_tasks.id
      RETURNING t.*;
    `;

    const { rows } = await client.query(query, [BATCH_SIZE, WORKER_ID, LEASE_SECONDS]);
    await client.query('COMMIT');
    return rows;
  } catch (err) {
    await client.query('ROLLBACK');
    throw err;
  } finally {
    client.release();
  }
}

/**
 * Function: markCompleted
 * Parameters: taskId (string UUID)
 * Use case: Marks a task as COMPLETED, clears its worker lock, and records
 *           when it finished after executeTaskHandler succeeds.
 */
async function markCompleted(taskId) {
  await pool.query(
    `UPDATE tasks
     SET status = 'COMPLETED',
         locked_by = NULL,
         locked_until = NULL,
         last_executed_at = NOW(),
         updated_at = NOW()
     WHERE id = $1;`,
    [taskId]
  );
}

/**
 * Function: markFailed
 * Parameters: taskId (string UUID), errorMessage (string)
 * Use case: Permanently marks a task as FAILED and saves the final error
 *           once all retries have been exhausted.
 */
async function markFailed(taskId, errorMessage) {
  await pool.query(
    `UPDATE tasks
     SET status = 'FAILED',
         locked_by = NULL,
         locked_until = NULL,
         last_error = $2,
         last_executed_at = NOW(),
         updated_at = NOW()
     WHERE id = $1;`,
    [taskId, errorMessage]
  );
}

/**
 * Function: scheduleRetryOrFail
 * Parameters: task (object from DB), errorMessage (string)
 * Use case: Handles failed runs by retrying with exponential backoff (2s, 4s, 8s...)
 *           if retries remain; otherwise delegates to markFailed.
 */
async function scheduleRetryOrFail(task, errorMessage) {
  const nextRetryCount = task.retry_count + 1;

  if (nextRetryCount <= task.max_retries) {
    const backoffSeconds = Math.pow(2, nextRetryCount);

    await pool.query(
      `UPDATE tasks
       SET status = 'RETRYING',
           retry_count = $2,
           execute_at = NOW() + ($3 || ' seconds')::interval,
           locked_by = NULL,
           locked_until = NULL,
           last_error = $4,
           updated_at = NOW()
       WHERE id = $1;`,
      [task.id, nextRetryCount, backoffSeconds, errorMessage]
    );

    logger.warn(
      { taskId: task.id, nextRetryCount, backoffSeconds, err: errorMessage },
      'Task scheduled for retry'
    );
    return;
  }

  await markFailed(task.id, errorMessage);
  logger.error({ taskId: task.id, err: errorMessage }, 'Task permanently failed');
}

/**
 * Function: processSingleTask
 * Parameters: task (object from DB)
 * Use case: Runs a single claimed task's handler and routes the outcome
 *           to either markCompleted (success) or scheduleRetryOrFail (error).
 */
export async function processSingleTask(task) {
  try {
    await executeTaskHandler(task);
    await markCompleted(task.id);
    logger.info({ taskId: task.id, taskType: task.task_type }, 'Task completed');
  } catch (err) {
    logger.error({ taskId: task.id, err: err.message }, 'Task execution failed');
    await scheduleRetryOrFail(task, err.message);
  }
}

/**
 * Function: recoverStaleLocks
 * Parameters: none
 * Use case: Rescues "zombie" tasks stuck in PROCESSING whose 30-second lease
 *           expired (e.g., if a worker crashed mid-job) by resetting them to RETRYING.
 */
export async function recoverStaleLocks() {
  const { rowCount } = await pool.query(
    `UPDATE tasks
     SET status = 'RETRYING',
         locked_by = NULL,
         locked_until = NULL,
         last_error = 'Worker lease expired (recovered)',
         updated_at = NOW()
     WHERE status = 'PROCESSING'
       AND locked_until < NOW();`
  );

  if (rowCount > 0) {
    logger.warn({ recoveredCount: rowCount }, 'Recovered stale processing tasks');
  }
}

/**
 * Function: startScheduler
 * Parameters: intervalMs (number, default 1000ms)
 * Use case: Starts the polling loop that recovers stale locks, claims due tasks,
 *           and processes them in parallel without overlapping ticks. Returns a stop function.
 */
export function startScheduler(intervalMs = 1000) {
  let isRunning = false;

  const timer = setInterval(async () => {
    if (isRunning) return; // Prevent overlapping ticks if a batch is slow
    isRunning = true;

    try {
      await recoverStaleLocks();
      const tasks = await claimDueTasks();
      if (tasks.length > 0) {
        await Promise.all(tasks.map((task) => processSingleTask(task)));
      }
    } catch (err) {
      logger.error({ err }, 'Scheduler poll cycle error');
    } finally {
      isRunning = false;
    }
  }, intervalMs);

  logger.info({ intervalMs, workerId: WORKER_ID }, 'Basic scheduler started');

  return () => {
    clearInterval(timer);
    logger.info('Basic scheduler stopped');
  };
}