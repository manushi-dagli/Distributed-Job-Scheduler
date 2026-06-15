# Distributed Job Scheduler with Workflow DAGs

A self-hosted job orchestration service that accepts task graphs via REST API, resolves dependencies using topological sort, and dispatches work to concurrent workers through RabbitMQ — with state-machine tracking, exponential backoff retries, crash recovery, and cascading failure propagation.

---

## Architecture

```
                        ┌─────────────────────────────────────────────────────┐
                        │                   FastAPI App                        │
                        │  POST /api/v1/jobs  ──► DAG Validation              │
                        │  GET  /api/v1/jobs/:id                              │
                        │  GET  /health                                        │
                        └────────────────────┬────────────────────────────────┘
                                             │ writes
                                             ▼
                                    ┌─────────────┐
                                    │  PostgreSQL  │  jobs, tasks, state
                                    └──────┬──────┘
                                           │ reads/writes
                                           ▼
                        ┌─────────────────────────────────────────────────────┐
                        │               Scheduler Loop (background)            │
                        │  • Topological dependency resolution                 │
                        │  • Promotes PENDING → READY when deps satisfied      │
                        │  • Dispatches READY tasks to RabbitMQ               │
                        │  • Detects crashed workers via Redis heartbeat       │
                        │  • Propagates failures downstream (CANCELLED)        │
                        └────────────────────┬────────────────────────────────┘
                                             │ publishes
                                             ▼
                                    ┌─────────────┐
                                    │  RabbitMQ   │  task_queue, result_queue,
                                    │             │  dead_letter_queue
                                    └──────┬──────┘
                                           │ consumes
                                ┌──────────┴──────────┐
                                ▼                     ▼
                          ┌──────────┐         ┌──────────┐
                          │ Worker 1 │   ...   │ Worker N │  (scale independently)
                          │ heartbeat│         │ heartbeat│
                          └──────────┘         └──────────┘
                                │                   │
                                └─────────┬─────────┘
                                          │ heartbeats
                                          ▼
                                    ┌──────────┐
                                    │  Redis   │  heartbeat keys, distributed locks
                                    └──────────┘
```

### Task Lifecycle (State Machine)

```
          ┌─────────┐
  submit  │ PENDING │ ◄─── crash recovery (re-enters dependency check)
 ────────►│         │
          └────┬────┘
               │ all dependencies SUCCEEDED
               ▼
          ┌─────────┐
          │  READY  │
          └────┬────┘
               │ dispatched to RabbitMQ
               ▼
          ┌─────────┐
          │ RUNNING │ ──── worker crash ──► PENDING (retry) or FAILED
          └────┬────┘
         ┌─────┴──────┐
         │             │
         ▼             ▼
   ┌──────────┐  ┌──────────┐
   │SUCCEEDED │  │ RETRYING │ ──► READY (backoff delay)
   └──────────┘  └──────┬───┘
   (terminal)           │ max retries exhausted
                        ▼
                   ┌────────┐       ┌───────────┐
                   │ FAILED │──────►│ CANCELLED │ (downstream tasks)
                   └────────┘       └───────────┘
                   (terminal)        (terminal)
```

---

## Features

| Feature | Description |
|---|---|
| **DAG Submission** | Submit jobs as JSON with tasks and named dependencies |
| **Topological Sort** | Kahn's algorithm validates DAG (no cycles) and determines execution order |
| **Parallel Execution** | Independent tasks run concurrently across multiple workers |
| **Retry with Backoff** | Configurable per-task max retries, exponential backoff (`base^attempt`, capped) |
| **Crash Recovery** | Workers send Redis heartbeats; scheduler requeues tasks from crashed workers |
| **Failure Propagation** | When a task permanently fails, all downstream dependents are CANCELLED |
| **Idempotent Workers** | Workers check task status before executing to avoid duplicate runs |
| **Dead Letter Queue** | Undeliverable messages routed to DLQ for inspection |
| **REST API** | Submit jobs, query status, list jobs by status |
| **Health Check** | `/health` endpoint checks Postgres + Redis connectivity |
| **Docker Compose** | Full stack (API + 2 workers + Postgres + RabbitMQ + Redis) in one command |
| **GitHub Actions CI** | Unit tests, integration tests, lint, and Docker build on every push |

---

## Quick Start

### Prerequisites

- Docker & Docker Compose v2
- Python 3.12+ (for local development)

### Run with Docker Compose

```bash
# 1. Clone the repo
git clone <your-repo-url>
cd distributed-job-scheduler

# 2. Copy environment config
cp .env.example .env

# 3. Start everything
docker compose up --build

# Scale workers (optional)
docker compose up --build --scale worker=4
```

The API will be available at `http://localhost:8000`.

- **API docs (Swagger):** http://localhost:8000/docs
- **RabbitMQ UI:** http://localhost:15672 (guest / guest)

---

## API Reference

### Submit a Job

```
POST /api/v1/jobs
Content-Type: application/json
```

```json
{
  "name": "daily-etl-pipeline",
  "description": "Extract → Transform → Load → Notify",
  "tasks": [
    {
      "name": "extract",
      "command": "echo",
      "args": { "message": "Extracting data..." }
    },
    {
      "name": "transform",
      "command": "sleep",
      "args": { "seconds": 2 },
      "dependencies": ["extract"]
    },
    {
      "name": "load",
      "command": "echo",
      "args": { "message": "Loading to warehouse" },
      "dependencies": ["transform"]
    },
    {
      "name": "notify-success",
      "command": "echo",
      "args": { "message": "Pipeline complete!" },
      "dependencies": ["load"]
    }
  ]
}
```

**Response `201`:**
```json
{
  "id": "3fa85f64-5717-4562-b3fc-2c963f66afa6",
  "name": "daily-etl-pipeline",
  "status": "PENDING",
  "tasks": [...]
}
```

### Get Job Status

```
GET /api/v1/jobs/{job_id}
```

### List Jobs

```
GET /api/v1/jobs?status=RUNNING&limit=20&offset=0
```

### Get Task Details

```
GET /api/v1/tasks/{task_id}
```

### Health Check

```
GET /health
```

---

## Local Development

```bash
# 1. Create virtual environment
python -m venv .venv && source .venv/bin/activate

# 2. Install dependencies
pip install -r requirements.txt

# 3. Start infrastructure only
docker compose up postgres rabbitmq redis -d

# 4. Copy and configure .env
cp .env.example .env

# 5. Run the API
uvicorn app.main:app --reload --port 8000

# 6. Run a worker (in a separate terminal)
python worker_main.py

# 7. Run tests
pytest
```

---

## Project Structure

```
distributed-job-scheduler/
├── app/
│   ├── api/
│   │   └── routes/
│   │       ├── jobs.py          # Job submission & query endpoints
│   │       ├── tasks.py         # Task details & heartbeat endpoint
│   │       └── health.py        # /health check
│   ├── core/
│   │   ├── config.py            # Pydantic settings (env-based config)
│   │   ├── database.py          # Async SQLAlchemy engine + session
│   │   ├── rabbitmq.py          # aio-pika connection, queue declaration
│   │   └── redis_client.py      # aioredis pool, distributed lock helper
│   ├── models/
│   │   ├── job.py               # Job SQLAlchemy model + JobStatus enum
│   │   └── task.py              # Task SQLAlchemy model + TaskStatus enum
│   ├── schemas/
│   │   ├── job.py               # Pydantic request/response schemas
│   │   └── task.py              # Task response + heartbeat schemas
│   ├── services/
│   │   ├── dag.py               # DAG validation (Kahn's algorithm)
│   │   ├── state_machine.py     # Valid state transitions table
│   │   └── scheduler.py         # Background scheduler loop
│   ├── worker/
│   │   ├── worker.py            # RabbitMQ consumer, heartbeat loop
│   │   └── executor.py          # Command registry + built-in handlers
│   └── main.py                  # FastAPI app, lifespan, router wiring
├── migrations/
│   └── init.sql                 # Reference SQL schema
├── tests/
│   ├── test_dag.py
│   ├── test_state_machine.py
│   └── test_executor.py
├── .github/
│   └── workflows/
│       └── ci.yml               # GitHub Actions: test, lint, docker build
├── Dockerfile                   # API container
├── Dockerfile.worker            # Worker container
├── docker-compose.yml           # Full stack orchestration
├── requirements.txt
├── pytest.ini
├── .env.example
└── worker_main.py               # Worker entry point
```

---

## Adding Custom Commands

Register handlers in [app/worker/executor.py](app/worker/executor.py):

```python
from app.worker.executor import register

@register("send_email")
async def send_email(args: dict):
    to = args["to"]
    subject = args["subject"]
    # ... your logic
    return {"sent": True, "recipient": to}
```

Then reference `"command": "send_email"` in your job payload.

---

## Configuration Reference

| Variable | Default | Description |
|---|---|---|
| `DATABASE_URL` | `postgresql+asyncpg://...` | Async PostgreSQL connection string |
| `RABBITMQ_URL` | `amqp://guest:guest@localhost` | RabbitMQ connection string |
| `REDIS_URL` | `redis://localhost:6379/0` | Redis connection string |
| `SCHEDULER_POLL_INTERVAL` | `5` | Seconds between scheduler ticks |
| `TASK_HEARTBEAT_INTERVAL` | `15` | Seconds between worker heartbeats |
| `WORKER_TIMEOUT_SECONDS` | `60` | Seconds before a running task is considered crashed |
| `MAX_RETRIES_DEFAULT` | `3` | Default max retries per task |
| `RETRY_BACKOFF_BASE` | `2` | Exponential backoff base (seconds) |
| `RETRY_BACKOFF_MAX` | `300` | Maximum retry delay cap (seconds) |

---

## Tech Stack

| Layer | Technology |
|---|---|
| API Framework | FastAPI (async) |
| Database | PostgreSQL 16 + SQLAlchemy 2.0 (asyncpg) |
| Message Broker | RabbitMQ 3.13 (aio-pika) |
| Cache / Locking | Redis 7 (redis-py async) |
| Containerization | Docker + Docker Compose |
| CI/CD | GitHub Actions |
| Testing | pytest + pytest-asyncio |

