# Developer Instructions

This document covers everything you need to develop, test, deploy, and extend the Distributed Job Scheduler.

---

## Table of Contents

1. [Prerequisites](#1-prerequisites)
2. [First-Time Setup](#2-first-time-setup)
3. [Running Locally (without Docker)](#3-running-locally-without-docker)
4. [Running with Docker Compose](#4-running-with-docker-compose)
5. [Running Tests](#5-running-tests)
6. [Making Your First Job Request](#6-making-your-first-job-request)
7. [Extending the System](#7-extending-the-system)
8. [Deploying to Production](#8-deploying-to-production)
9. [Troubleshooting](#9-troubleshooting)
10. [GitHub Repository Setup](#10-github-repository-setup)

---

## 1. Prerequisites

| Tool | Minimum Version | Install |
|---|---|---|
| Python | 3.12 | https://python.org |
| Docker | 24+ | https://docs.docker.com/get-docker/ |
| Docker Compose | v2.x | Bundled with Docker Desktop |
| Git | 2.x | https://git-scm.com |

---

## 2. First-Time Setup

```bash
# Clone the repository (once it's on GitHub)
git clone https://github.com/<your-username>/distributed-job-scheduler.git
cd distributed-job-scheduler

# Create a Python virtual environment
python -m venv .venv
source .venv/bin/activate          # Linux/macOS
# .venv\Scripts\activate           # Windows

# Install all dependencies
pip install -r requirements.txt

# Copy the example environment file
cp .env.example .env
# Edit .env if your local ports differ from the defaults
```

---

## 3. Running Locally (without Docker)

This mode runs the API and workers on your machine while infrastructure runs in Docker.

### Step 1 — Start infrastructure

```bash
docker compose up postgres rabbitmq redis -d
```

Wait until all three services are healthy:
```bash
docker compose ps   # all should show "healthy"
```

### Step 2 — Start the API

```bash
uvicorn app.main:app --reload --port 8000
```

You should see:
```
INFO  Starting Distributed Job Scheduler v1.0.0
INFO  Scheduler started, polling every 5s
INFO  Uvicorn running on http://0.0.0.0:8000
```

### Step 3 — Start one or more workers

Open a new terminal for each worker:

```bash
source .venv/bin/activate
python worker_main.py
```

Each worker gets a unique ID like `worker-12345-ab3f92c1`.

### Step 4 — Open Swagger UI

Visit http://localhost:8000/docs to interact with the API interactively.

---

## 4. Running with Docker Compose

### Full stack (recommended for testing the complete system)

```bash
# Build and start everything
docker compose up --build

# Run in detached mode
docker compose up --build -d

# View logs
docker compose logs -f api
docker compose logs -f worker

# Scale workers
docker compose up --scale worker=4

# Stop and clean up
docker compose down
docker compose down -v   # also removes volumes (resets DB)
```

### Services and their ports

| Service | Port | Notes |
|---|---|---|
| API | http://localhost:8000 | Swagger at /docs |
| RabbitMQ UI | http://localhost:15672 | guest / guest |
| PostgreSQL | localhost:5432 | user: scheduler, db: scheduler_db |
| Redis | localhost:6379 | |

---

## 5. Running Tests

### Unit tests (no infrastructure needed)

```bash
pytest tests/test_dag.py tests/test_state_machine.py tests/test_executor.py -v
```

### All tests with coverage (requires running infrastructure)

```bash
# Ensure postgres, rabbitmq, redis are running
docker compose up postgres rabbitmq redis -d

pytest --cov=app --cov-report=term-missing
```

### Run a single test file

```bash
pytest tests/test_dag.py -v
```

### Run a specific test

```bash
pytest tests/test_dag.py::TestValidateAndSort::test_cycle_raises -v
```

### Expected output (unit tests — no infrastructure required)

```
tests/test_dag.py::TestValidateAndSort::test_linear_chain PASSED
tests/test_dag.py::TestValidateAndSort::test_cycle_raises PASSED
tests/test_dag.py::TestValidateAndSort::test_unknown_dependency_raises PASSED
tests/test_dag.py::TestValidateAndSort::test_diamond_dag PASSED
tests/test_state_machine.py::TestStateMachine::test_pending_to_ready PASSED
tests/test_executor.py::test_echo_command PASSED
... (all green)
```

---

## 6. Making Your First Job Request

### Simple linear pipeline

```bash
curl -s -X POST http://localhost:8000/api/v1/jobs \
  -H "Content-Type: application/json" \
  -d '{
    "name": "hello-world",
    "tasks": [
      {
        "name": "step-1",
        "command": "echo",
        "args": { "message": "Step 1 running" }
      },
      {
        "name": "step-2",
        "command": "sleep",
        "args": { "seconds": 1 },
        "dependencies": ["step-1"]
      },
      {
        "name": "step-3",
        "command": "echo",
        "args": { "message": "Pipeline done!" },
        "dependencies": ["step-2"]
      }
    ]
  }' | python -m json.tool
```

Save the `id` from the response, then poll status:

```bash
JOB_ID="<paste-job-id-here>"
curl -s http://localhost:8000/api/v1/jobs/$JOB_ID | python -m json.tool
```

### Diamond DAG (parallel tasks)

```bash
curl -s -X POST http://localhost:8000/api/v1/jobs \
  -H "Content-Type: application/json" \
  -d '{
    "name": "diamond-dag",
    "tasks": [
      { "name": "start",  "command": "echo", "args": { "message": "start" } },
      { "name": "left",   "command": "sleep", "args": { "seconds": 2 }, "dependencies": ["start"] },
      { "name": "right",  "command": "sleep", "args": { "seconds": 1 }, "dependencies": ["start"] },
      { "name": "finish", "command": "echo", "args": { "message": "done" }, "dependencies": ["left", "right"] }
    ]
  }'
```

`left` and `right` will run in parallel. `finish` starts only after both complete.

### Test retry behavior

```bash
curl -s -X POST http://localhost:8000/api/v1/jobs \
  -H "Content-Type: application/json" \
  -d '{
    "name": "retry-test",
    "tasks": [
      { "name": "will-fail", "command": "fail", "args": { "reason": "testing retry" }, "max_retries": 2 }
    ]
  }'
```

This task will attempt execution 3 times (1 initial + 2 retries) with exponential backoff (2s, 4s), then reach FAILED.

### Test cycle detection (should return 422)

```bash
curl -s -X POST http://localhost:8000/api/v1/jobs \
  -H "Content-Type: application/json" \
  -d '{
    "name": "cycle-test",
    "tasks": [
      { "name": "a", "command": "echo", "args": {}, "dependencies": ["b"] },
      { "name": "b", "command": "echo", "args": {}, "dependencies": ["a"] }
    ]
  }'
# Returns 422: "Cycle detected in task DAG"
```

---

## 7. Extending the System

### Adding a new command handler

Edit [app/worker/executor.py](app/worker/executor.py):

```python
from app.worker.executor import register

@register("send_slack")
async def send_slack_notification(args: dict):
    channel = args["channel"]
    message = args["message"]
    # call Slack API here
    return {"sent": True, "channel": channel}
```

Then use `"command": "send_slack"` in your job payload.

### Adding a new API endpoint

1. Create a route file in [app/api/routes/](app/api/routes/)
2. Register it in [app/main.py](app/main.py):
   ```python
   from app.api.routes import your_new_route
   app.include_router(your_new_route.router, prefix="/api/v1")
   ```

### Adding a database column

1. Add the column to the SQLAlchemy model in [app/models/](app/models/)
2. Add the corresponding SQL to [migrations/init.sql](migrations/init.sql)
3. For production use, integrate Alembic for migrations:
   ```bash
   pip install alembic
   alembic init alembic
   alembic revision --autogenerate -m "add my column"
   alembic upgrade head
   ```

---

## 8. Deploying to Production

### Environment checklist

- [ ] Set `DEBUG=false`
- [ ] Use strong passwords for Postgres, RabbitMQ
- [ ] Set `DATABASE_URL`, `RABBITMQ_URL`, `REDIS_URL` to your production services
- [ ] Use managed services (RDS, ElastiCache, Amazon MQ) or self-hosted with TLS
- [ ] Set `WORKER_TIMEOUT_SECONDS` based on your longest expected task duration
- [ ] Tune `DATABASE_POOL_SIZE` based on expected concurrency

### Docker image build

```bash
# Build production images
docker build -t your-registry/scheduler-api:v1.0.0 .
docker build -f Dockerfile.worker -t your-registry/scheduler-worker:v1.0.0 .

# Push to registry
docker push your-registry/scheduler-api:v1.0.0
docker push your-registry/scheduler-worker:v1.0.0
```

### Kubernetes (basic)

```yaml
# api-deployment.yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: scheduler-api
spec:
  replicas: 2
  template:
    spec:
      containers:
        - name: api
          image: your-registry/scheduler-api:v1.0.0
          envFrom:
            - secretRef:
                name: scheduler-secrets
---
# worker-deployment.yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: scheduler-worker
spec:
  replicas: 4    # scale this based on load
  template:
    spec:
      containers:
        - name: worker
          image: your-registry/scheduler-worker:v1.0.0
          envFrom:
            - secretRef:
                name: scheduler-secrets
```

---

## 9. Troubleshooting

### API won't start: "could not connect to server"

Postgres isn't ready. Wait for:
```bash
docker compose ps postgres   # should show "healthy"
```

### Tasks stuck in RUNNING forever

The worker crashed without updating state. The scheduler will detect this after `WORKER_TIMEOUT_SECONDS` (default: 60s) via the missing heartbeat and requeue or fail the task.

Force immediate recovery:
```bash
docker compose restart worker
```

### RabbitMQ connection refused

Check RabbitMQ is running and healthy:
```bash
docker compose ps rabbitmq
docker compose logs rabbitmq
```

The API uses `connect_robust` which retries automatically; if you see repeated connection errors, check firewall rules or the `RABBITMQ_URL` in `.env`.

### Tasks are not being dispatched

1. Check the scheduler is running: look for `"Scheduler started"` in API logs
2. Check all dependencies are SUCCEEDED: `GET /api/v1/jobs/{id}`
3. Verify a worker is running: `docker compose ps worker`

### "Unknown command" error

The command string in your job payload doesn't match any registered handler in [executor.py](app/worker/executor.py). Built-in commands: `echo`, `sleep`, `fail`, `shell`.

### View raw queue messages

Open the RabbitMQ management UI at http://localhost:15672 → Queues → `task_queue` → Get messages.

---

## 10. GitHub Repository Setup

```bash
cd distributed-job-scheduler

# Initialize git
git init
git add .
git commit -m "Initial commit: Distributed Job Scheduler MVP"

# Create repository on GitHub (using GitHub CLI)
gh repo create distributed-job-scheduler --public --source=. --remote=origin

# Or manually:
# 1. Create repo at github.com/new
# 2. git remote add origin https://github.com/<your-username>/distributed-job-scheduler.git

# Push
git branch -M main
git push -u origin main
```

GitHub Actions CI will trigger automatically on push. It runs:
- Unit tests (no infra needed)
- Integration tests (spins up Postgres, RabbitMQ, Redis in CI)
- Ruff linting + format check
- Docker build validation

### Recommended branch protection rules (GitHub Settings → Branches)

- Require PR reviews before merging to `main`
- Require status checks: `test`, `lint`, `docker`
- Dismiss stale PR approvals when new commits are pushed

---

## Quick Reference Card

```bash
# Start full stack
docker compose up --build

# Scale workers
docker compose up --scale worker=4

# Run unit tests
pytest tests/test_dag.py tests/test_state_machine.py tests/test_executor.py -v

# Submit a job
curl -X POST http://localhost:8000/api/v1/jobs \
  -H "Content-Type: application/json" \
  -d '{"name":"test","tasks":[{"name":"t1","command":"echo","args":{"message":"hi"}}]}'

# Check job status
curl http://localhost:8000/api/v1/jobs/<job-id>

# Health check
curl http://localhost:8000/health

# API docs
open http://localhost:8000/docs

# RabbitMQ UI
open http://localhost:15672
```
