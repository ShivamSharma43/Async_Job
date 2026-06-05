# Async Job Processing Service



A production-style asynchronous job processing backend built using FastAPI, PostgreSQL, SQLAlchemy (async), asyncio workers, and WebSockets.



The service accepts long-running statistics computation jobs and processes them asynchronously with realtime progress updates, retry handling, cancellation support, and crash recovery.



---



## Problem Statement



Given a list of numbers (up to 100k items), the service computes:



* Mean

* Median

* Standard deviation

* Minimum

* Maximum



The system intentionally simulates long-running work so that asynchronous execution, worker queues, retries, cancellation, progress tracking, and recovery mechanisms become meaningful and observable.



---



## Features



### Core Backend Features



* Async FastAPI REST API

* PostgreSQL persistence layer

* SQLAlchemy async ORM

* Background worker pool using asyncio

* Queue-based asynchronous processing

* Configurable worker concurrency

* Configurable retry limits

* JSON-based persistent job storage



### Job Lifecycle Management



Supported job states:



```text

queued

processing

retrying

completed

failed

cancelling

cancelled

```



Lifecycle examples:



```text

queued → processing → completed

processing → retrying → queued

processing → cancelling → cancelled

```



### Realtime Progress Updates



* WebSocket-based realtime progress streaming

* Polling-based status retrieval

* Incremental progress tracking during chunked processing



### Reliability Features



* Automatic retry mechanism

* Retry exhaustion handling

* Graceful shutdown handling

* Crash recovery on restart

* Recovery of interrupted jobs

* Persistent job durability using PostgreSQL as source of truth



### Cancellation Support



* Cancel queued jobs

* Cancel actively running jobs

* Cooperative cancellation model

* Graceful worker interruption



### Observability



* Structured logging

* Worker/job association logging

* Retry and cancellation logs

* Recovery logs during startup

* Concurrent worker activity visibility



---



## Architecture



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



## Key Design Decisions



### PostgreSQL as Source of Truth



The in-memory queue is used only as an execution channel. All job state is persisted in PostgreSQL to support durability and recovery after crashes or restarts.



### Chunked Processing



Jobs are processed in chunks with artificial delays (`asyncio.sleep`) to:



* Simulate long-running workloads

* Make async processing observable

* Enable progress tracking

* Allow cancellation checks between chunks



### Cooperative Cancellation



Workers periodically check job state in the database between chunks instead of forcefully terminating execution.



This avoids inconsistent state and mirrors real-world async worker systems.



### Recovery-First Design



On startup:



* Interrupted `processing` jobs are recovered

* Pending `queued/retrying` jobs are re-enqueued

* Retry limits are respected



This allows recovery from server crashes/restarts without losing jobs.



---



## API Endpoints



| Method | Endpoint                | Description               |

| ------ | ----------------------- | ------------------------- |

| POST   | `/jobs`                 | Submit a new job          |

| GET    | `/jobs/{job_id}`        | Fetch job status/result   |

| POST   | `/jobs/{job_id}/cancel` | Cancel a job              |

| WS     | `/ws/jobs/{job_id}`     | Realtime progress updates |

| GET    | `/health`               | Health check              |



---



## Example API Usage



### Submit Job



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



### Fetch Job Status



```http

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



### WebSocket Progress Updates



```text

ws://localhost:8000/ws/jobs/{job_id}

```



Example event:



```json

{

  "progress": 40

}

```



---



## Configuration



Environment variables:



| Variable              | Description                 | Default |

| --------------------- | --------------------------- | ------- |

| `DATABASE_URL`        | PostgreSQL connection URL   | —       |

| `MAX_WORKERS`         | Concurrent worker count     | 5       |

| `MAX_RETRIES`         | Retry limit                 | 3       |

| `JOB_CHUNK_SIZE`      | Numbers processed per chunk | 10000   |

| `CHUNK_DELAY_SECONDS` | Artificial processing delay | 1.0     |



---



## Setup



### 1. Create Virtual Environment



```bash

python -m venv venv

```



Activate environment:



#### Windows



```bash

.\venv\Scripts\Activate.ps1

```



#### Linux/macOS



```bash

source venv/bin/activate

```



### 2. Install Dependencies



```bash

pip install -r requirements.txt

```



### 3. Configure PostgreSQL



Create database:



```sql

CREATE DATABASE jobsdb;

```



Update `.env`:



```env

DATABASE_URL=postgresql+asyncpg://postgres:password@localhost/jobsdb

```



### 4. Run Server



```bash

uvicorn app.main:app --reload

```



---



## Testing Performed



### Functional Testing



* Job submission

* Progress tracking

* Statistics computation

* Cancellation flow

* Retry handling

* Result persistence

* WebSocket updates



### Concurrency Testing



Tested with ~50 concurrent job submissions.



Observed:



* API responsiveness remained stable

* Submission throughput remained consistent

* Worker concurrency stayed bounded by `MAX_WORKERS`

* Backlog depth increased completion latency linearly

* Queueing behavior remained stable under load



### Crash Recovery Testing



Tested:



* Server shutdown during processing

* Restart recovery

* Interrupted-job requeueing



Observed:



* Jobs persisted safely

* Interrupted jobs resumed automatically after restart

* No completed jobs were lost



### Failure Scenario Testing



Tested:



* Invalid concurrent requests

* Simulated worker failures

* Retry exhaustion

* PostgreSQL outage handling

* WebSocket disconnect handling



Observed:



* Invalid requests were isolated cleanly

* Retries functioned correctly

* Database outages failed gracefully

* Worker pool remained stable



---



## Pragmatic Tradeoffs



### Why No Redis/Celery/RabbitMQ?



The assignment explicitly encouraged building the orchestration manually.



Using asyncio workers and PostgreSQL kept the system lightweight while still demonstrating:



* Concurrency

* Retries

* Recovery

* Queue orchestration

* Realtime updates



### Why PostgreSQL Instead of In-Memory State?



Persistent storage was required to support:



* Crash recovery

* Restart durability

* Retry tracking

* Reliable job lifecycle management



### Why Artificial Delays?



Statistics computation alone finishes too quickly for async orchestration to matter.



Artificial chunk delays make:



* Progress tracking

* Cancellation

* Retries

* WebSocket updates

* Concurrency behavior



observable and testable.



---



## Future Improvements



* Persistent distributed queue instead of in-memory `asyncio.Queue`

* Horizontal worker scaling across processes/machines

* Metrics and monitoring dashboards

* Structured JSON logging

* Authentication and rate limiting

* Better WebSocket subscription management

* Smarter retry backoff strategies

* Database migration tooling (Alembic)

* Streaming large payload ingestion instead of large JSON blobs



---



## Development Notes



Initial implementation started with SQLite and synchronous-style processing, but PostgreSQL was later adopted to support durable persistence and crash recovery.



The architecture evolved from simple background tasks into:



* Queue-based execution

* Configurable worker pools

* Persistent recovery logic

* Realtime WebSocket updates

* Cooperative cancellation

* Retry handling



Testing primarily focused on:



* Concurrency behavior

* Failure recovery

* Graceful shutdown handling

* Operational robustness under load



---



## Final Notes



The project intentionally prioritizes:



* Reliability

* Observability

* Asynchronous behavior

* Recovery handling

* Pragmatic systems design



over excessive framework usage or over-engineering.



The goal was to demonstrate understanding of how real-world asynchronous backend systems behave under concurrency, failures, cancellation, and restarts.

