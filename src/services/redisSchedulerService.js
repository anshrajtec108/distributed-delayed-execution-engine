import { pool } from '../config/db.js';
import { redisClient } from '../config/redis.js';
import { logger } from '../config/logger.js';
import {
  claimDueTasks,
  processSingleTask,
  recoverStaleLocks,
} from './schedulerService.js';

const ZSET_KEY = 'delayed_tasks';
const LOOKAHEAD_MINUTES = 15;
const DISPATCH_BATCH_SIZE = 50;

/**
 * Atomic Lua script:
 * 1. Find up to LIMIT task IDs with score <= nowMs
 * 2. Remove them from the ZSET immediately so no other instance grabs them
 * 3. Return the claimed IDs
 */
const CLAIM_DUE_TASKS_LUA = `
  local key = KEYS[1]
  local nowMs = tonumber(ARGV[1])
  local limit = tonumber(ARGV[2])

  local taskIds = redis.call('ZRANGEBYSCORE', key, '-inf', nowMs, 'LIMIT', 0, limit)
  if #taskIds > 0 then
    redis.call('ZREM', key, unpack(taskIds))
  end
  return taskIds
`;

/**
 * Function: promoteUpcomingTasks
 * Parameters: none
 * Use case: Runs every 60s. Pulls tasks due in the next 15 minutes from Postgres
 *           into the Redis ZSET hot window so we don't poll Postgres every second.
 */
async function promoteUpcomingTasks() {
  const query = `
    SELECT id, execute_at
    FROM tasks
    WHERE status IN ('SCHEDULED', 'RETRYING')
      AND execute_at <= NOW() + ($1 || ' minutes')::interval
    ORDER BY execute_at ASC
    LIMIT 500;
  `;

  const { rows } = await pool.query(query, [LOOKAHEAD_MINUTES]);
  if (rows.length === 0) return;

  // Build pipeline: ZADD delayed_tasks <timestamp_ms> <task_id>
  const pipeline = redisClient.pipeline();
  for (const row of rows) {
    const score = new Date(row.execute_at).getTime();
    pipeline.zadd(ZSET_KEY, score, row.id);
  }
  await pipeline.exec();

  logger.info({ promotedCount: rows.length }, 'Promoted upcoming tasks to Redis ZSET');
}

/**
 * Function: claimDueTaskIdsFromRedis
 * Parameters: none
 * Use case: Atomically fetches and removes due task IDs from Redis using Lua.
 *           Prevents double-dispatch even if multiple API/scheduler instances run.
 */
async function claimDueTaskIdsFromRedis() {
  const nowMs = Date.now();
  const taskIds = await redisClient.eval(
    CLAIM_DUE_TASKS_LUA,
    1,
    ZSET_KEY,
    nowMs,
    DISPATCH_BATCH_SIZE
  );
  return taskIds;
}

/**
 * Function: startRedisScheduler
 * Parameters: onTasksDue (async callback receiving array of task IDs)
 * Use case: Starts the 60s Postgres->Redis promoter and the 1s Redis Lua dispatcher.
 *           Returns a cleanup function for graceful shutdown.
 */

export async function startRedisScheduler(onTasksDue) {
  if (redisClient.status === 'wait') {
    await redisClient.connect().catch((err) => {
      logger.warn({ err: err.message }, 'Redis unavailable on startup; running in PG fallback mode');
    });
  }

  let isDispatching = false;
  let lastFallbackLog = 0;

  // 1-second Dispatcher Loop with automatic PostgreSQL fallback
  const dispatcherTimer = setInterval(async () => {
    if (isDispatching) return;
    isDispatching = true;

    try {
      // FAST PATH: Redis is healthy -> use ZSET Lua pop
      if (redisClient.status === 'ready') {
        const dueIds = await claimDueTaskIdsFromRedis();
        if (dueIds.length > 0) {
          logger.info({ count: dueIds.length, dueIds }, 'Claimed due tasks from Redis');
          await onTasksDue(dueIds);
        }
        return;
      }

      // FALLBACK PATH: Redis is down -> silently switch to PostgreSQL poller!
      if (Date.now() - lastFallbackLog > 10_000) {
        logger.warn('Redis is down — executing due tasks via PostgreSQL fallback');
        lastFallbackLog = Date.now();
      }
      await recoverStaleLocks();
      const tasks = await claimDueTasks();
      if (tasks.length > 0) {
        await Promise.all(tasks.map((task) => processSingleTask(task)));
      }
    } catch (err) {
      logger.error({ err: err.message }, 'Dispatcher loop error');
    } finally {
      isDispatching = false;
    }
  }, 1_000);
  if (redisClient.status === 'ready') {
  await promoteUpcomingTasks().catch((err) =>
    logger.error({ err: err.message }, 'Initial task promotion failed')
  );
  }
  // 60-second Promoter Loop (only runs when Redis is ready)
  const promoterTimer = setInterval(async () => {
    if (redisClient.status !== 'ready') return;
    try {
      await promoteUpcomingTasks();
    } catch (err) {
      logger.error({ err: err.message }, 'Redis promoter loop error');
    }
  }, 60_000);

  return async () => {
    clearInterval(promoterTimer);
    clearInterval(dispatcherTimer);
    await redisClient.quit().catch(() => {});
    logger.info('Scheduler stopped');
  };
}