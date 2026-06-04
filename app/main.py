"""
Application entrypoint: wires routes, DB bootstrap, worker pool, crash recovery.
"""
import logging
from contextlib import asynccontextmanager

from fastapi import FastAPI
from fastapi.responses import JSONResponse
from fastapi.exceptions import RequestValidationError

from app.database import init_db
from app.routes import jobs
from app.worker import recover_interrupted_jobs, start_workers, stop_workers

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)


@asynccontextmanager
async def lifespan(app: FastAPI):
    # Startup
    await init_db()
    start_workers()
    await recover_interrupted_jobs()  # requeue crash-interrupted jobs
    yield
    # Shutdown
    await stop_workers()


app = FastAPI(title="Async Job Processing Service", lifespan=lifespan)

app.include_router(jobs.router)


@app.exception_handler(RequestValidationError)
async def validation_handler(request, exc: RequestValidationError):
    """Clean 422 with readable messages for bad input."""
    return JSONResponse(
        status_code=422,
        content={"error": "validation_error", "detail": exc.errors()},
    )


@app.get("/health")
async def health():
    return {"status": "ok"}