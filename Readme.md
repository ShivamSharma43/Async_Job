````md
# Async Job Processing Service

A production-style asynchronous job processing backend built using FastAPI, PostgreSQL, SQLAlchemy (async), asyncio workers, and WebSockets.

The service accepts long-running statistics computation jobs and processes them asynchronously with realtime progress updates, retry handling, cancellation support, and crash recovery.

---

# Problem Statement

Given a list of numbers (up to 100k items), the service computes:

- Mean
- Median
- Standard deviation
- Minimum
- Maximum

The system intentionally simulates long-running work so that asynchronous execution, worker queues, retries, cancellation, progress tracking, and recovery mechanisms become meaningful and observable.

---

# Features

## Core Backend Features
- Async FastAPI REST API
- PostgreSQL persistence layer
- SQLAlchemy async ORM
- Background worker pool using asyncio
- Queue-based asynchronous processing
- Configurable worker concurrency
- Configurable retry limits
- JSON-based persistent job storage

---

# Job Lifecycle Management

Supported job states:

```text
queued
processing
retrying
completed
failed
cancelling
cancelled
````

Lifecycle examples:

```text
queued → processing → completed
```

```text
processing → retrying → queued
```

```text
processing → cancelling → cancelled
```

---

# Realtime Progress Updates

* WebSocket-based realtime progress streaming
* Polling-based status retrieval
* Incremental progress tracking during chunked processing

---

# Reliability Features

* Automatic retry mechanism
* Retry exhaustion handling
* Graceful shutdown handling
* Crash recovery on restart
* Recovery of interrupted jobs
* Persistent job durability using PostgreSQL as source of truth

---

# Cancellation Support

* Cancel queued jobs
* Cancel actively running jobs
* Cooperative cancellation model
* Graceful worker interruption

---

# Observability

* Structured logging
* Worker/job association logging
* Retry and cancellation logs
* Recovery logs during startup
* Concurrent worker activity visibility

---

# Architecture

```text
CLIENT
  ↓ HTTP / WebSocket
FastAPI API Layer
  ↓ persist
PostgreSQL (source of truth)
  ↓ enqueue
asyncio.Queue
  ↓ consumed by
Async Worker Pool
  ↓ chunked computation
Statistics Processor
  ↓ progress events
WebSocket Manager
```

---

# Key Design Decisions

## PostgreSQL as Source of Truth

The in-memory queue is used only as an execution channel. All job state is persisted in PostgreSQL to support durability and recovery after crashes or restarts.

---

## Chunked Processing

Jobs are processed in chunks with artificial delays (`asyncio.sleep`) to:

* simulate long-running workloads
* make async processing observable
* enable progress tracking
* allow cancellation checks between chunks

---

## Cooperative Cancellation

Workers periodically check job state in the database between chunks instead of forcefully terminating execution.

This avoids inconsistent state and mirrors real-world async worker systems.

---

## Recovery-First Design

On startup:

* interrupted `processing` jobs are recovered
* pending `queued/retrying` jobs are re-enqueued
* retry limits are respected

This allows recovery from server crashes/restarts without losing jobs.

---

# API Endpoints

| Method | Endpoint                | Description               |
| ------ | ----------------------- | ------------------------- |
| POST   | `/jobs`                 | Submit a new job          |
| GET    | `/jobs/{job_id}`        | Fetch job status/result   |
| POST   | `/jobs/{job_id}/cancel` | Cancel a job              |
| WS     | `/ws/jobs/{job_id}`     | Realtime progress updates |
| GET    | `/health`               | Health check              |

---

# Example API Usage

## Submit Job

```bash
curl -X POST http://localhost:8000/jobs \
-H "Content-Type: application/json" \
-d '{"numbers":[1,2,3,4,5]}'
```

Response:

```json
{
  "job_id": "uuid",
  "status": "queued"
}
```

---

## Fetch Job Status

```bash
GET /jobs/{job_id}
```

Example response:

```json
{
  "job_id": "uuid",
  "status": "processing",
  "progress": 60,
  "retry_count": 0,
  "result": null,
  "error": null
}
```

---

## WebSocket Progress Updates

```bash
ws://localhost:8000/ws/jobs/{job_id}
```

Example event:

```json
{
  "progress": 40
}
```

---

# Configuration

Environment variables:

| Variable              | Description                 | Default |
| --------------------- | --------------------------- | ------- |
| `DATABASE_URL`        | PostgreSQL connection URL   | —       |
| `MAX_WORKERS`         | Concurrent worker count     | 5       |
| `MAX_RETRIES`         | Retry limit                 | 3       |
| `JOB_CHUNK_SIZE`      | Numbers processed per chunk | 10000   |
| `CHUNK_DELAY_SECONDS` | Artificial processing delay | 1.0     |

---

# Setup

## 1. Create Virtual Environment

```bash
python -m venv venv
```

Activate:

### Windows

```bash
.\venv\Scripts\Activate.ps1
```

### Linux/macOS

```bash
source venv/bin/activate
```

---

## 2. Install Dependencies

```bash
pip install -r requirements.txt
```

---

## 3. Configure PostgreSQL

Create database:

```sql
CREATE DATABASE jobsdb;
```

Update `.env`:

```env
DATABASE_URL=postgresql+asyncpg://postgres:password@localhost/jobsdb
```

---

## 4. Run Server

```bash
uvicorn app.main:app --reload
```

---

# Testing Performed

## Functional Testing

* Job submission
* Progress tracking
* Statistics computation
* Cancellation flow
* Retry handling
* Result persistence
* WebSocket updates

---

## Concurrency Testing

Tested with ~50 concurrent job submissions.

Observed:

* API responsiveness remained stable
* Submission throughput remained consistent
* Worker concurrency stayed bounded by `MAX_WORKERS`
* Backlog depth increased completion latency linearly
* Queueing behavior remained stable under load

---

## Crash Recovery Testing

Tested:

* server shutdown during processing
* restart recovery
* interrupted-job requeueing

Observed:

* jobs persisted safely
* interrupted jobs resumed automatically after restart
* no completed jobs were lost

---

## Failure Scenario Testing

Tested:

* invalid concurrent requests
* simulated worker failures
* retry exhaustion
* PostgreSQL outage handling
* websocket disconnect handling

Observed:

* invalid requests were isolated cleanly
* retries functioned correctly
* database outages failed gracefully
* worker pool remained stable

---

# Pragmatic Tradeoffs

## Why no Redis/Celery/RabbitMQ?

The assignment explicitly encouraged building the orchestration manually.

Using asyncio workers and PostgreSQL kept the system lightweight while still demonstrating:

* concurrency
* retries
* recovery
* queue orchestration
* realtime updates

---

## Why PostgreSQL Instead of In-Memory State?

Persistent storage was required to support:

* crash recovery
* restart durability
* retry tracking
* reliable job lifecycle management

---

## Why Artificial Delays?

Statistics computation alone finishes too quickly for async orchestration to matter.

Artificial chunk delays make:

* progress tracking
* cancellation
* retries
* websocket updates
* concurrency behavior

observable and testable.

---

# What I Would Improve With More Time

* Persistent distributed queue instead of in-memory asyncio.Queue
* Horizontal worker scaling across processes/machines
* Metrics/monitoring dashboards
* Structured JSON logging
* Authentication & rate limiting
* Better websocket subscription management
* Smarter retry backoff strategies
* Database migration tooling (Alembic)
* Streaming large payload ingestion instead of large JSON blobs

---

# Development Notes / Timeline

Initial implementation started with SQLite and synchronous-style processing, but PostgreSQL was later adopted to support durable persistence and crash recovery.

The architecture evolved from simple background tasks into:

* queue-based execution
* configurable worker pools
* persistent recovery logic
* realtime websocket updates
* cooperative cancellation
* retry handling

A significant amount of testing focused on:

* concurrency behavior
* failure recovery
* graceful shutdown handling
* operational robustness under load

---


# Final Notes

The project intentionally prioritizes:

* reliability
* observability
* asynchronous behavior
* recovery handling
* pragmatic systems design

over excessive framework usage or over-engineering.

The goal was to demonstrate understanding of how real-world asynchronous backend systems behave under concurrency, failures, cancellation, and restarts.

```
```
