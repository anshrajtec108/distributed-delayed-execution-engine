Distributed Delayed-Execution Engine

A fault-tolerant, distributed job scheduling and delayed webhook execution engine built with **Node.js**, **PostgreSQL**, **Redis (`ZSET` + Lua)**, and **RabbitMQ**.

Designed to eliminate the bottlenecks of naive database polling, this engine schedules future tasks with **~1–2s minimum (max ~3s)** end-to-end execution latency while guaranteeing **zero data loss** during infrastructure outages via automatic circuit-breaker fallback.

---

## Architecture Diagram

```text
  Client / Upstream Service
            │
            │ POST /api/tasks (Idempotency-Key header)
            ▼
  ┌───────────────────┐
  │   Express API     │  Zod validation + Idempotency check
  │  (src/server.js)  │
  └─────────┬─────────┘
            │
     ┌──────┴──────────────────────────────────────┐
     │                                             │
     ▼ (1) Durable Write                           ▼ (2) Fast-Path (if due ≤ 15 min)
┌─────────────────────────┐             ┌─────────────────────────┐
│       PostgreSQL        │             │          Redis          │
│   (Source of Truth)     │             │  ZSET: "delayed_tasks"  │
│  tasks table + statuses │             │  (15-min hot window)    │
└───────────┬─────────────┘             └───────────┬─────────────┘
            │                                       │
            │ 60s Promoter (safety net)             │ 1s Dispatcher
            │──────────────────────────────►        │ Atomic Lua Script
            │                                       │ (ZRANGEBYSCORE + ZREM)
            │                                       ▼
            │                          ┌─────────────────────────┐
            │ (Fallback if Redis down) │        RabbitMQ         │
            │  FOR UPDATE SKIP LOCKED  │  "delayed_tasks_queue"  │
            └───────────────►          │   (Durable + Persistent)│
                                       └───────────┬─────────────┘
                                                   │
                                                   │ prefetch(1)
                                                   ▼
                                       ┌─────────────────────────┐
                                       │   Standalone Worker     │
                                       │     (src/worker.js)     │
                                       │  Executes webhook with  │
                                       │  timeout + retry logic  │
                                       └───────────┬─────────────┘
                                                   │
                                                   ▼
                                       Target Callback URL (HTTP POST)
Core Engineering & How It WorksPostgreSQL as the Durable Source of TruthEvery task is first persisted in PostgreSQL (tasks table) with lifecycle statuses:SCHEDULED → PROCESSING → COMPLETED (or RETRYING / FAILED / DEAD_LETTER / CANCELLED).Redis ZSET 15-Minute Hot WindowInstead of polling PostgreSQL every second, only tasks due within the next 15 minutes live in Redis (delayed_tasks), scored by Unix timestamp in milliseconds (execute_at).Write-Through Fast-Path (1–2s min, ~3s max Latency)When a task is created for within 15 minutes (or immediately due), the API writes it directly to Redis right after inserting into PostgreSQL. Combined with the 1-second dispatcher tick, end-to-end execution finishes in 1–2 seconds minimum (max ~3 seconds)—avoiding any 60-second promoter wait.A verified live run completed in 2.47 seconds from API request to webhook delivery.Atomic Lock-Free Claiming with LuaEvery 1 second, the dispatcher runs a Lua script inside Redis that performs ZRANGEBYSCORE and ZREM as a single atomic operation. Even with multiple scheduler instances running concurrently, a task ID can never be double-dispatched.Decoupled Execution via RabbitMQThe scheduler never executes webhooks directly. It publishes due task IDs as persistent JSON messages to a durable RabbitMQ queue (delayed_tasks_queue). Separate worker.js processes consume messages one at a time (prefetch(1)), atomically claim the row in PostgreSQL, execute the callback, and ack only after completion.60-Second Self-Healing PromoterA background loop promotes upcoming tasks (due within 15 minutes) from PostgreSQL into Redis every 60 seconds, acting as a safety net for long-range tasks and any jobs created during a Redis outage.Key FeaturesHigh-Precision Scheduling: Supports both absolute ISO timestamps (executeAt) and relative delays (delayMs).End-to-End Idempotency: Reads the Idempotency-Key HTTP header so duplicate client retries return the existing task (200 OK, idempotentReplay: true) without re-executing or re-queuing.Zero Data Loss: Durable PostgreSQL storage + durable RabbitMQ queues with persistent messages.Horizontal Scalability: Lock-free Redis Lua claiming + PostgreSQL row-level locking (FOR UPDATE SKIP LOCKED) allow multiple API, scheduler, and worker instances to run safely in parallel.Full Lifecycle REST API: Schedule (POST), fetch by ID (GET), filter/paginate (GET), cancel (DELETE/POST), and manually retry (POST).Strict Input Validation & Structured Logging: Zod schema validation on all inputs and structured JSON logging via Pino.Error Handling & Production ResilienceFailure ScenarioHow the Engine Handles ItRedis Goes Down Mid-FlightAutomatic Circuit-Breaker Fallback: When redisClient.status !== 'ready', the dispatcher seamlessly falls back to PostgreSQL polling (FOR UPDATE SKIP LOCKED)—tasks continue executing with zero data loss and zero crash. Once Redis restarts, ioredis auto-reconnects and switches back to the fast path.Worker Crashes Mid-TaskStale-Lock Recovery: Every claimed task has a locked_until lease timestamp. If a worker dies before acknowledging, the stale-lock recovery routine resets expired PROCESSING tasks so another worker can pick them up.Downstream Webhook Fails / Times OutRetries & Exponential Backoff: Transient failures transition tasks to RETRYING up to max_retries. Permanent failures move to DEAD_LETTER so poison-pill tasks never block the queue.RabbitMQ Temporarily Has No WorkersDurable Buffering: Because delayed_tasks_queue is durable and messages are persistent, RabbitMQ buffers ready tasks safely until a worker comes online.Graceful Shutdown (SIGINT / SIGTERM)Stops intervals, closes the HTTP server, quits Redis, closes the RabbitMQ channel/connection, and drains the PostgreSQL pool cleanly before exiting.Why This Architecture? (Advantages)Low Database Load: Cuts PostgreSQL read queries from 60x/min (naive 1s polling) down to 1x/min for the promoter.Sub-3-Second Execution Precision: Write-through Redis ZSET + 1s Lua dispatcher delivers ~1–2s min / ~3s max execution latency.Fault Isolation: Slow or hanging webhooks run inside isolated worker.js processes and never slow down the HTTP API or scheduler.Production-Ready Patterns: Demonstrates real-world distributed systems concepts (atomic Lua scripting, circuit-breaker fallback, idempotency, fair-dispatch queues, and graceful teardown) without heavy external dependencies.Getting Started1. Start Infrastructure (PostgreSQL, Redis, RabbitMQ)Bashdocker compose up -d
PostgreSQL: localhost:5432 (delayed_engine)Redis: localhost:6379RabbitMQ AMQP: localhost:5672RabbitMQ Management UI: http://localhost:15672 (guest / guest)2. Configure Environment (.env)Code snippetPORT=3000
DATABASE_URL=postgres://postgres:postgres123@localhost:5432/delayed_engine
REDIS_URL=redis://127.0.0.1:6379
RABBITMQ_URL=amqp://guest:guest@127.0.0.1:5672
3. Install & Run Both ProcessesBashnpm install

# Terminal 1: API Server + Scheduler
node src/server.js

# Terminal 2: Standalone Worker
node src/worker.js
Example API RequestPOST http://localhost:3000/api/tasksHeaders:HTTPContent-Type: application/json
Idempotency-Key: order-webhook-903
Body:{
  "taskType": "send_webhook",
  "callbackUrl": "[https://httpbin.org/post](https://httpbin.org/post)",
  "delayMs": 2000,
  "maxRetries": 3,
  "payload": {
    "event": "payment.succeeded",
    "orderId": "ORD-903"
  }
}