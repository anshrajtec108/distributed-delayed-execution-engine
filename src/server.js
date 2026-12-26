import app from './app.js';
import { env } from './config/env.js';
import { logger } from './config/logger.js';
import { pool } from './config/db.js';
import { startScheduler } from './services/schedulerService.js';
import { startRedisScheduler } from './services/redisSchedulerService.js';
import { connectRabbitMQ, publishTasksToQueue, closeRabbitMQ } from './config/rabbitmq.js';

await connectRabbitMQ();

const stopScheduler = await startRedisScheduler(async (taskIds) => {
  await publishTasksToQueue(taskIds);
  logger.info({ count: taskIds.length, taskIds }, 'Published due tasks to RabbitMQ');
});

const server = app.listen(env.port, () => {
  logger.info(`Server running on http://localhost:${env.port}`);
});

async function shutdown(signal) {
  logger.info({ signal }, 'Shutting down server...');
  await stopScheduler();
  server.close(async () => {
    logger.info('HTTP server closed');
    await pool.end();
    logger.info('PostgreSQL pool closed');
    process.exit(0);
  });
}

process.on('SIGINT', () => shutdown('SIGINT'));
process.on('SIGTERM', () => shutdown('SIGTERM'));