"""
Worker pool + job queue + crash recovery.

Design:
  - A single in-memory asyncio.Queue holds job_ids awaiting processing.
  - MAX_WORKERS coroutines consume the queue concurrently.
  - PostgreSQL is the source of truth; the queue is just an execution channel.
  - On startup we requeue any 'processing' jobs (crash recovery) and any
    'queued'/'retrying' jobs (so a restart doesn't lose pending work).

Cancellation is cooperative: workers check the DB status between chunks.
Retries are handled by re-enqueueing with incremented retry_count.
"""
import asyncio
import logging
from datetime import datetime, timezone

from sqlalchemy import select, update

from app.config import settings
from app.database import get_session
from app.models import Job, JobStatus
from app.services.statistics_service import compute_statistics_streamed
from app.websocket_manager import ws_manager

logger = logging.getLogger("worker")

# In-memory execution queue (job_id as str)
job_queue: asyncio.Queue[str] = asyncio.Queue()

_worker_tasks: list[asyncio.Task] = []


async def enqueue_job(job_id: str) -> None:
    await job_queue.put(job_id)


# ----------------------------------------------------------------------------
# DB helpers
# ----------------------------------------------------------------------------
async def _set_status(job_id: str, **fields) -> None:
    async with get_session() as session:
        await session.execute(
            update(Job).where(Job.id == job_id).values(**fields)
        )
        await session.commit()


async def _get_status(job_id: str) -> str | None:
    async with get_session() as session:
        res = await session.execute(select(Job.status).where(Job.id == job_id))
        row = res.scalar_one_or_none()
        return row


# ----------------------------------------------------------------------------
# Cancellation-aware sleep
# ----------------------------------------------------------------------------
async def _cancellable_sleep(seconds: float) -> None:
    """Sleep in small slices (keeps cancellation responsive)."""
    slice_size = 0.25
    remaining = seconds
    while remaining > 0:
        await asyncio.sleep(min(slice_size, remaining))
        remaining -= slice_size


# ----------------------------------------------------------------------------
# Core job processing
# ----------------------------------------------------------------------------
async def _process_job(job_id: str, worker_id: int) -> None:
    # Load job
    async with get_session() as session:
        job = await session.get(Job, job_id)
        if job is None:
            logger.warning("Job %s not found, skipping", job_id)
            return
        # If it was cancelled while queued, finalize.
        if job.status in (JobStatus.CANCELLING, JobStatus.CANCELLED):
            await _finalize_cancel(job_id, worker_id)
            return
        numbers = list(job.input_data.get("numbers", []))
        retry_count = job.retry_count

    # Mark processing
    await _set_status(
        job_id,
        status=JobStatus.PROCESSING,
        started_at=datetime.now(timezone.utc),
        progress=0,
    )
    logger.info(
    "Worker %d started job %s",
    worker_id,
    job_id
)
    await ws_manager.broadcast(job_id, {"status": JobStatus.PROCESSING, "progress": 0})

    try:
        async for progress, result in compute_statistics_streamed(
            numbers, sleep_fn=_cancellable_sleep
        ):
            # Cooperative cancellation check between chunks
            current = await _get_status(job_id)
            if current in (JobStatus.CANCELLING, JobStatus.CANCELLED):
                await _finalize_cancel(job_id, worker_id)
                return

            if result is None:
                # intermediate progress
                await _set_status(job_id, progress=progress)
                await ws_manager.broadcast(job_id, {"progress": progress})
                
                # to test worker failure....  

                # if progress >= 50:
                #     raise Exception("Simulated processing failure")
            else:
                # final result
                await _set_status(
                    job_id,
                    status=JobStatus.COMPLETED,
                    progress=100,
                    result=result,
                    error=None,
                    completed_at=datetime.now(timezone.utc),
                )
                await ws_manager.broadcast(
                    job_id,
                    {"progress": 100, "status": JobStatus.COMPLETED, "result": result},
                )
                logger.info(
    "Worker %d completed job %s",
    worker_id,
    job_id
)

    except asyncio.CancelledError:
        # App shutdown mid-job: leave as 'processing' so crash-recovery requeues it.
        logger.warning("Job %s interrupted (worker cancelled)", job_id)
        raise

    except Exception as exc:  # unexpected failure -> retry logic
        logger.exception(
    "Worker %d failed job %s: %s",
    worker_id,
    job_id,
    exc
)
        await _handle_failure(job_id, retry_count, str(exc))


async def _handle_failure(job_id: str, retry_count: int, error: str) -> None:
    new_retry = retry_count + 1
    if new_retry <= settings.max_retries:
        await _set_status(
            job_id,
            status=JobStatus.RETRYING,
            retry_count=new_retry,
            error=error,
        )
        await ws_manager.broadcast(
            job_id, {"status": JobStatus.RETRYING, "retry_count": new_retry}
        )
        # Re-enqueue; small backoff before requeue
        await asyncio.sleep(0.5)
        await _set_status(job_id, status=JobStatus.QUEUED)
        await enqueue_job(job_id)
        logger.info("Job %s requeued (retry %d)", job_id, new_retry)
    else:
        await _set_status(
            job_id,
            status=JobStatus.FAILED,
            error="Maximum retries exceeded",
            completed_at=datetime.now(timezone.utc),
        )
        await ws_manager.broadcast(
            job_id, {"status": JobStatus.FAILED, "error": "Maximum retries exceeded"}
        )
        logger.error("Job %s permanently failed", job_id)


async def _finalize_cancel(job_id: str, worker_id: int) -> None:
    await _set_status(
        job_id,
        status=JobStatus.CANCELLED,
        error="Job cancelled by user",
        completed_at=datetime.now(timezone.utc),
    )
    await ws_manager.broadcast(job_id, {"status": JobStatus.CANCELLED})
    logger.info(
    "Worker %d cancelled job %s",
    worker_id,
    job_id
)


# ----------------------------------------------------------------------------
# Worker loop
# ----------------------------------------------------------------------------
async def worker(worker_id: int) -> None:
    logger.info("Worker %d started", worker_id)
    while True:
        job_id = await job_queue.get()
        try:
            await _process_job(job_id, worker_id)
        except asyncio.CancelledError:
            # graceful shutdown
            job_queue.task_done()
            raise
        except Exception:
            logger.exception("Worker %d crashed on job %s", worker_id, job_id)
        finally:
            try:
                job_queue.task_done()
            except ValueError:
                pass


# ----------------------------------------------------------------------------
# Startup / shutdown
# ----------------------------------------------------------------------------
async def recover_interrupted_jobs() -> None:
    """
    Crash recovery on startup.

    - Jobs stuck in 'processing' were interrupted -> increment retry_count,
      requeue if under limit else fail.
    - Jobs in 'queued'/'retrying' simply need re-enqueueing (in-memory queue
      is lost on restart).
    """
    async with get_session() as session:
        # Interrupted (processing) jobs
        res = await session.execute(
            select(Job).where(Job.status == JobStatus.PROCESSING)
        )
        interrupted = res.scalars().all()

        for job in interrupted:
            job.retry_count += 1
            if job.retry_count <= settings.max_retries:
                job.status = JobStatus.QUEUED
                logger.info("Recovering interrupted job %s (requeue)", job.id)
            else:
                job.status = JobStatus.FAILED
                job.error = "Maximum retries exceeded"
                job.completed_at = datetime.now(timezone.utc)
                logger.warning("Interrupted job %s exceeded retries -> failed", job.id)

        # Pending jobs lost from in-memory queue
        res2 = await session.execute(
            select(Job).where(Job.status.in_([JobStatus.QUEUED, JobStatus.RETRYING]))
        )
        pending = res2.scalars().all()
        for job in pending:
            job.status = JobStatus.QUEUED

        await session.commit()

        requeue_ids = [str(j.id) for j in interrupted if j.status == JobStatus.QUEUED]
        requeue_ids += [str(j.id) for j in pending]

    for jid in requeue_ids:
        await enqueue_job(jid)
    logger.info("Recovery requeued %d jobs", len(requeue_ids))


def start_workers() -> None:
    for i in range(settings.max_workers):
        task = asyncio.create_task(worker(i + 1))
        _worker_tasks.append(task)
    logger.info("Started %d workers", settings.max_workers)


async def stop_workers() -> None:
    for task in _worker_tasks:
        task.cancel()
    await asyncio.gather(*_worker_tasks, return_exceptions=True)
    _worker_tasks.clear()
    logger.info("Workers stopped")