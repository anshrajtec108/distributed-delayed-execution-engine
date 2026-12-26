# ⚡ Distributed Delayed-Execution Engine

![Node.js](https://img.shields.io/badge/Node.js-22-339933?style=flat-square&logo=nodedotjs&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16-4169E1?style=flat-square&logo=postgresql&logoColor=white)
![Redis](https://img.shields.io/badge/Redis-7_(ZSET_+_Lua)-DC382D?style=flat-square&logo=redis&logoColor=white)
![RabbitMQ](https://img.shields.io/badge/RabbitMQ-3-FF6600?style=flat-square&logo=rabbitmq&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?style=flat-square&logo=docker&logoColor=white)

A fault-tolerant, distributed job scheduling and delayed webhook execution engine. Schedule tasks for seconds, minutes, or days in the future with **~1–2s minimum (max ~3s)** execution latency and **zero data loss** during service outages.

---

## 🎯 The Problem It Solves

Scheduling future tasks in production usually breaks in one of three ways:

| Common Approach | Why It Breaks |
| :--- | :--- |
| **`setTimeout()` in Node.js** | Tasks vanish forever if the server crashes or restarts. |
| **Polling PostgreSQL every 1s** | Hammers the database with `60x/min` queries and slows down as the table grows. |
| **Multiple server instances** | Two servers grab the same due job and **double-execute** the webhook. |

### ✅ How This Engine Solves It
* **Zero Data Loss:** PostgreSQL stores every task durably before anything else happens.
* **Low Database Load:** A Redis `ZSET` 15-minute hot window cuts DB polling from `60x/min` down to `1x/min`.
* **No Double-Execution:** An atomic **Redis Lua script** (`ZRANGEBYSCORE` + `ZREM`) pops each task exactly once—even across multiple instances.
* **Fast Execution (1–2s min / ~3s max):** Write-through to Redis fires near-term tasks immediately (*verified live run: **2.47s** end-to-end*).
* **Survives Outages:** If Redis goes down, a circuit-breaker automatically falls back to PostgreSQL (`FOR UPDATE SKIP LOCKED`) until Redis recovers.

---

## 🏗️ Architecture

```text
  Client / Service
         │
         │ POST /api/tasks (Idempotency-Key)
         ▼
  ┌──────────────────┐
  │   Express API    │  Zod validation + Idempotency check
  │  (src/server.js) │
  └────────┬─────────┘
           │
     ┌─────┴────────────────────────────────────────┐
     │                                              │
     ▼ (1) Durable Write                            ▼ (2) Fast-Path (if due ≤ 15 min)
┌────────────────────────┐              ┌────────────────────────┐
│      PostgreSQL        │              │         Redis          │
│   (Source of Truth)    │              │  ZSET: "delayed_tasks" │
│  tasks + status state  │              │  (15-min hot window)   │
└──────────┬─────────────┘              └──────────┬─────────────┘
           │                                       │
           │ 60s Promoter (safety net)             │ 1s Dispatcher
           │─────────────────────────────►         │ Atomic Lua Script
           │                                       │ (ZRANGEBYSCORE + ZREM)
           │                                       ▼
           │                          ┌────────────────────────┐
           │ (Fallback if Redis down) │        RabbitMQ        │
           │  FOR UPDATE SKIP LOCKED  │ "delayed_tasks_queue"  │
           └──────────────►           │  (Durable + Persistent)│
                                      └──────────┬─────────────┘
                                                 │
                                                 │ prefetch(1)
                                                 ▼
                                      ┌────────────────────────┐
                                      │   Standalone Worker    │
                                      │    (src/worker.js)     │
                                      │  Webhook + Retry Logic │
                                      └──────────┬─────────────┘
                                                 │
                                                 ▼
                                     Target Callback URL (POST)
```

---

## 🛡️ Error Handling & Resilience

| Failure Scenario | What Happens |
| :--- | :--- |
| **Redis goes down** | Circuit-breaker switches to PostgreSQL polling automatically—zero crashes, zero dropped jobs. Auto-reconnects when Redis comes back. |
| **Worker crashes mid-task** | Expired `locked_until` leases are recovered by stale-lock cleanup so another worker finishes the job. |
| **Webhook fails / times out** | Retries with exponential backoff up to `max_retries`, then moves to `DEAD_LETTER`. |
| **Duplicate client request** | `Idempotency-Key` header returns the existing task (`200 OK`, `idempotentReplay: true`). |
| **No workers online** | RabbitMQ buffers persistent messages safely until a worker starts up. |
| **Server shutdown (`SIGINT`)** | Cleanly stops timers, drains HTTP, closes Redis, RabbitMQ, and PostgreSQL connections. |

---

## ✨ Key Features

* **Flexible Scheduling:** Schedule via exact ISO timestamp (`executeAt`) or relative delay (`delayMs`).
* **Full Lifecycle REST API:** Schedule (`POST`), fetch by ID (`GET`), list/filter (`GET`), cancel (`DELETE`/`POST`), and manual retry (`POST`).
* **Decoupled Workers:** Heavy or slow webhook calls run in `src/worker.js` and never block the API.
* **Production Tooling:** Zod request validation, Pino structured JSON logging, and Docker Compose setup.

---

## 🚀 Quick Start / Installation

### Prerequisites
* **Node.js** v18+ (tested on v22)
* **Docker Desktop** (running)

### 1. Clone the Repository
```bash
git clone https://github.com/anshrajtec108/distributed-delayed-execution-engine.git
cd distributed-delayed-execution-engine
```

### 2. Install Dependencies
```bash
npm install
```

### 3. Start PostgreSQL, Redis & RabbitMQ
```bash
docker compose up -d
```

| Service | Address | Notes |
| :--- | :--- | :--- |
| **PostgreSQL** | `localhost:5432` | Database: `delayed_engine` |
| **Redis** | `localhost:6379` | Hot window `ZSET` |
| **RabbitMQ** | `localhost:5672` | UI: `http://localhost:15672` (`guest` / `guest`) |

### 4. Create `.env` File
Create a `.env` file in the root folder:
```env
PORT=3000
DATABASE_URL=postgres://postgres:postgres123@localhost:5432/delayed_engine
REDIS_URL=redis://127.0.0.1:6379
RABBITMQ_URL=amqp://guest:guest@127.0.0.1:5672
```

### 5. Run Both Processes
Open **two terminals**:

```bash
# Terminal 1: API Server + Scheduler
node src/server.js

# Terminal 2: Standalone Worker
node src/worker.js
```

---

## 📡 Example API Request

**`POST http://localhost:3000/api/tasks`**

```http
Content-Type: application/json
Idempotency-Key: order-webhook-903
```

```json
{
  "taskType": "send_webhook",
  "callbackUrl": "https://httpbin.org/post",
  "delayMs": 2000,
  "maxRetries": 3,
  "payload": {
    "event": "payment.succeeded",
    "orderId": "ORD-903"
  }
}
```

**Response (`201 Created`):** Executes in **~2–3 seconds** and transitions to `COMPLETED`.

---

## 🔌 API Endpoints

| Method | Endpoint | Description |
| :--- | :--- | :--- |
| `POST` | `/api/tasks` | Schedule a new delayed task (supports `Idempotency-Key`) |
| `GET` | `/api/tasks` | List tasks (filter by `status`, `limit`, `offset`) |
| `GET` | `/api/tasks/:id` | Get a single task by UUID |
| `DELETE` | `/api/tasks/:id` | Cancel a scheduled task |
| `POST` | `/api/tasks/:id/retry` | Manually retry a failed task |

---

## 🧑‍💻 Author

**Ansh Raj** — Backend & Distributed Systems Developer
