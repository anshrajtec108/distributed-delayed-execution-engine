import { logger } from '../config/logger.js';

const handlers = {
  // Example handler 1: release an unpaid e-commerce ticket reservation
  async release_ticket(task) {
    logger.info(
      { taskId: task.id, orderId: task.payload.orderId, seat: task.payload.seat },
      'Releasing unpaid ticket reservation'
    );
    // Simulated business work (e.g., inventory release)
    await new Promise((resolve) => setTimeout(resolve, 100));
  },

  // Example handler 2: generic webhook-only task
  async send_webhook(task) {
    if (!task.callback_url) {
      throw new Error('send_webhook task requires a callback_url');
    }
  },
};

export async function executeTaskHandler(task) {
  const handler = handlers[task.task_type];
  if (!handler) {
    throw new Error(`No handler registered for task_type: ${task.task_type}`);
  }

  // 1. Run internal domain logic
  await handler(task);

  // 2. Notify client via callback_url if provided
  if (task.callback_url) {
    const response = await fetch(task.callback_url, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        taskId: task.id,
        taskType: task.task_type,
        status: 'COMPLETED',
        payload: task.payload,
        executedAt: new Date().toISOString(),
      }),
      signal: AbortSignal.timeout(5000),
    });

    if (!response.ok) {
      throw new Error(`Callback webhook failed with HTTP ${response.status}`);
    }
  }
}