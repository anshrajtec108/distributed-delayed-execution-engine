import amqp from 'amqplib';
import { logger } from './logger.js';

export const TASK_QUEUE = 'delayed_tasks_queue';

const RABBITMQ_URL = process.env.RABBITMQ_URL || 'amqp://localhost:5672';

let connection = null;
let channel = null;

/**
 * Function: connectRabbitMQ
 * Parameters: none
 * Use case: Opens the connection & channel to RabbitMQ and declares a durable queue
 *           so messages survive a RabbitMQ restart.
 */
export async function connectRabbitMQ() {
  if (channel) return channel;

  connection = await amqp.connect(RABBITMQ_URL);
  channel = await connection.createChannel();

  // durable: true keeps the queue definition if RabbitMQ restarts
  await channel.assertQueue(TASK_QUEUE, { durable: true });

  connection.on('error', (err) => {
    logger.error({ err: err.message }, 'RabbitMQ connection error');
  });

  connection.on('close', () => {
    logger.warn('RabbitMQ connection closed');
    channel = null;
    connection = null;
  });

  logger.info({ queue: TASK_QUEUE }, 'Connected to RabbitMQ');
  return channel;
}

/**
 * Function: publishTasksToQueue
 * Parameters: taskIds (array of UUID strings)
 * Use case: Pushes ready task IDs to RabbitMQ as persistent JSON messages.
 */
export async function publishTasksToQueue(taskIds) {
  const ch = await connectRabbitMQ();
  for (const taskId of taskIds) {
    const payload = Buffer.from(JSON.stringify({ taskId }));
    ch.sendToQueue(TASK_QUEUE, payload, { persistent: true });
  }
}

/**
 * Function: closeRabbitMQ
 * Parameters: none
 * Use case: Gracefully closes the channel and connection on shutdown.
 */
export async function closeRabbitMQ() {
  try {
    if (channel) await channel.close();
    if (connection) await connection.close();
    logger.info('RabbitMQ connection closed cleanly');
  } catch (err) {
    logger.error({ err: err.message }, 'Error closing RabbitMQ');
  }
}