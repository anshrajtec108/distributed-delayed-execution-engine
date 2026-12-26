import { z } from 'zod';
import { logger } from '../config/logger.js';
import { redisClient } from '../config/redis.js';
import {
  createTask,
  getTaskById,
  listTasks,
  cancelTask,
  retryTask,
} from '../services/taskService.js';


const scheduleTaskSchema = z
  .object({
    taskType: z.string().min(1, 'taskType is required').max(100),
    payload: z.record(z.any()).optional().default({}),
    executeAt: z.string().datetime({ offset: true }).optional(),
    delayMs: z.number().int().min(0).optional(),
    callbackUrl: z.string().url().optional(),
    maxRetries: z.number().int().min(0).max(10).optional().default(3),
  })
  .refine((data) => data.executeAt !== undefined || data.delayMs !== undefined, {
    message: 'Either executeAt (ISO timestamp) or delayMs (milliseconds) must be provided',
  });

export async function scheduleTask(req, res, next) {
  try {
    const parsed = scheduleTaskSchema.safeParse(req.body);
    if (!parsed.success) {
      return res.status(400).json({
        error: 'Validation failed',
        details: parsed.error.flatten().fieldErrors,
      });
    }

    const { taskType, payload, executeAt, delayMs, callbackUrl, maxRetries } = parsed.data;
    const idempotencyKey = req.get('Idempotency-Key') || null;

    // Normalize delayMs or executeAt into a single UTC Date
    const scheduledTime = executeAt
      ? new Date(executeAt)
      : new Date(Date.now() + delayMs);

    const { task, created } = await createTask({
      taskType,
      payload,
      executeAt: scheduledTime.toISOString(),
      callbackUrl,
      maxRetries,
      idempotencyKey,
    });
    // Fast-path: if newly created and due within 15 minutes, push straight to Redis
    const LOOKAHEAD_MS = 15 * 60 * 1000;
    const executeAtMs = new Date(task.execute_at).getTime();

    if (created && executeAtMs <= Date.now() + LOOKAHEAD_MS && redisClient.status === 'ready') {
      await redisClient.zadd('delayed_tasks', executeAtMs, task.id);
    }
    logger.info(
      { taskId: task.id, taskType: task.task_type, created, executeAt: task.execute_at },
      created ? 'Task scheduled' : 'Duplicate request returned existing task'
    );

    return res.status(created ? 201 : 200).json({
      idempotentReplay: !created,
      task,
    });
  } catch (err) {
    next(err);
  }
}


const uuidSchema = z.string().uuid('Invalid task ID format');

const listQuerySchema = z.object({
  status: z
    .enum([
      'PENDING',
      'SCHEDULED',
      'PROCESSING',
      'COMPLETED',
      'FAILED',
      'RETRYING',
      'CANCELLED',
      'DEAD_LETTER',
    ])
    .optional(),
  limit: z.coerce.number().int().min(1).max(100).default(20),
  offset: z.coerce.number().int().min(0).default(0),
});

// ... keep existing scheduleTaskSchema and scheduleTask here ...

export async function fetchTask(req, res, next) {
  try {
    const parsedId = uuidSchema.safeParse(req.params.id);
    if (!parsedId.success) {
      return res.status(400).json({ error: 'Invalid UUID format' });
    }

    const task = await getTaskById(parsedId.data);
    if (!task) {
      return res.status(404).json({ error: 'Task not found' });
    }

    return res.status(200).json({ task });
  } catch (err) {
    next(err);
  }
}

export async function fetchTasks(req, res, next) {
  try {
    const parsed = listQuerySchema.safeParse(req.query);
    if (!parsed.success) {
      return res.status(400).json({ error: 'Invalid query parameters' });
    }

    const tasks = await listTasks(parsed.data);
    return res.status(200).json({ count: tasks.length, tasks });
  } catch (err) {
    next(err);
  }
}

export async function removeTask(req, res, next) {
  try {
    const parsedId = uuidSchema.safeParse(req.params.id);
    if (!parsedId.success) {
      return res.status(400).json({ error: 'Invalid UUID format' });
    }

    const { task, cancelled } = await cancelTask(parsedId.data);
    if (!task) {
      return res.status(404).json({ error: 'Task not found' });
    }
    if (!cancelled) {
      return res.status(409).json({
        error: `Cannot cancel task in '${task.status}' state`,
        task,
      });
    }

    logger.info({ taskId: task.id }, 'Task cancelled');
    return res.status(200).json({ task });
  } catch (err) {
    next(err);
  }
}

export async function manualRetryTask(req, res, next) {
  try {
    const parsedId = uuidSchema.safeParse(req.params.id);
    if (!parsedId.success) {
      return res.status(400).json({ error: 'Invalid UUID format' });
    }

    const { task, retried } = await retryTask(parsedId.data);
    if (!task) {
      return res.status(404).json({ error: 'Task not found' });
    }
    if (!retried) {
      return res.status(409).json({
        error: `Cannot retry task in '${task.status}' state`,
        task,
      });
    }

    logger.info({ taskId: task.id }, 'Task manually queued for retry');
    return res.status(200).json({ task });
  } catch (err) {
    next(err);
  }
}