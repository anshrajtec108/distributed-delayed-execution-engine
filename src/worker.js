import { pool } from './config/db.js';
import { logger } from './config/logger.js';
import { connectRabbitMQ, closeRabbitMQ, TASK_QUEUE } from './config/rabbitmq.js';
import { processSingleTask } from './services/schedulerService.js';

/**
 * Function: startWorker
 * Parameters: none
 * Use case: Consumes task IDs from RabbitMQ one at a time, fetches the task
 *           from Postgres, executes it, and acknowledges the message.
 */
async function startWorker() {
  const channel = await connectRabbitMQ();

  // Only take 1 unacknowledged message at a time (fair dispatch across workers)
  channel.prefetch(1);

  logger.info({ queue: TASK_QUEUE }, 'Worker listening for tasks...');

  channel.consume(TASK_QUEUE, async (msg) => {
    if (!msg) return;

    let taskId;
    try {
      const content = JSON.parse(msg.content.toString());
      taskId = content.taskId;

      // Atomically claim the task in Postgres so it won't be re-promoted
      const { rows } = await pool.query(
        `UPDATE tasks
         SET status = 'PROCESSING',
             locked_by = $2,
             locked_until = NOW() + interval '30 seconds',
             updated_at = NOW()
         WHERE id = $1
           AND status IN ('SCHEDULED', 'RETRYING')
         RETURNING *;`,
        [taskId, `worker-${process.pid}`]
      );

      if (rows.length === 0) {
        logger.info({ taskId }, 'Task already claimed or completed — skipping');
        channel.ack(msg);
        return;
      }

      await processSingleTask(rows[0]);
      channel.ack(msg);
    } catch (err) {
      logger.error({ taskId, err: err.message }, 'Worker error processing message');
      // Ack to prevent infinite poison-pill loop (retries are handled in Postgres)
      channel.ack(msg);
    }
  });
}

async function shutdown(signal) {
  logger.info({ signal }, 'Shutting down worker...');
  await closeRabbitMQ();
  await pool.end();
  process.exit(0);
}

process.on('SIGINT', () => shutdown('SIGINT'));
process.on('SIGTERM', () => shutdown('SIGTERM'));

startWorker().catch((err) => {
  logger.error({ err: err.message }, 'Worker failed to start');
  process.exit(1);
});