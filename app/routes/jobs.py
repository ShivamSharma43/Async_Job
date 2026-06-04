"""
HTTP routes for job submission, status, cancellation, and the WebSocket endpoint.
"""
import uuid

from fastapi import APIRouter, Depends, HTTPException, WebSocket, WebSocketDisconnect
from sqlalchemy.ext.asyncio import AsyncSession

from app.database import get_db
from app.models import Job, JobStatus
from app.schemas import (
    CancelResponse,
    JobCreateRequest,
    JobCreateResponse,
    JobStatusResponse,
)
from app.websocket_manager import ws_manager
from app.worker import enqueue_job

router = APIRouter()


@router.post("/jobs", response_model=JobCreateResponse, status_code=201)
async def create_job(payload: JobCreateRequest, db: AsyncSession = Depends(get_db)):
    """Accept a job immediately: persist + enqueue, return without processing."""
    job = Job(
        status=JobStatus.QUEUED,
        progress=0,
        input_data={"numbers": payload.numbers},
        retry_count=0,
    )
    try:
        db.add(job)
        await db.commit()
        await db.refresh(job)

    except Exception:
        await db.rollback()

        raise HTTPException(
            status_code=503,
            detail="Database temporarily unavailable"
        )

    # Push to in-memory execution queue
    await enqueue_job(str(job.id))

    return JobCreateResponse(job_id=job.id, status=job.status)


@router.get("/jobs/{job_id}", response_model=JobStatusResponse)
async def get_job(job_id: uuid.UUID, db: AsyncSession = Depends(get_db)):
    job = await db.get(Job, job_id)
    if job is None:
        raise HTTPException(status_code=404, detail="Job not found")

    return JobStatusResponse(
        job_id=job.id,
        status=job.status,
        progress=job.progress,
        retry_count=job.retry_count,
        result=job.result,
        error=job.error,
    )


@router.post("/jobs/{job_id}/cancel", response_model=CancelResponse)
async def cancel_job(job_id: uuid.UUID, db: AsyncSession = Depends(get_db)):
    job = await db.get(Job, job_id)
    if job is None:
        raise HTTPException(status_code=404, detail="Job not found")

    if job.status in JobStatus.TERMINAL:
        raise HTTPException(
            status_code=409, detail=f"Job already {job.status}, cannot cancel"
        )

    # Cooperative cancel: flag it; worker transitions to cancelled.
    job.status = JobStatus.CANCELLING
    await db.commit()
    await ws_manager.broadcast(str(job_id), {"status": JobStatus.CANCELLING})

    return CancelResponse(job_id=job.id, status=job.status)


@router.websocket("/ws/jobs/{job_id}")
async def job_ws(websocket: WebSocket, job_id: str):
    """
    Realtime progress. Sends current state on connect, streams updates, and
    closes once the job reaches a terminal state.
    """
    await ws_manager.connect(job_id, websocket)
    try:
        # Send a snapshot immediately on connect
        from app.database import get_session

        async with get_session() as session:
            try:
                job = await session.get(Job, uuid.UUID(job_id))
            except ValueError:
                await websocket.send_json({"error": "invalid job_id"})
                await websocket.close()
                return

            if job is None:
                await websocket.send_json({"error": "job not found"})
                await websocket.close()
                return

            await websocket.send_json(
                {"status": job.status, "progress": job.progress}
            )
            if job.status in JobStatus.TERMINAL:
                await websocket.close()
                return

        # Keep the connection alive; broadcasts come from the worker.
        # We just wait on the client; disconnect ends the loop.
        while True:
            await websocket.receive_text()

    except WebSocketDisconnect:
        pass
    finally:
        await ws_manager.disconnect(job_id, websocket)