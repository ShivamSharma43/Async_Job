"""
load_test.py
------------
Submits ~50 concurrent jobs and tracks them to completion.

Usage::

    python load_test.py

Prerequisites:
    pip install httpx
    # server must be running: uvicorn app.main:app --reload
"""

from __future__ import annotations

import asyncio
import random
import time
from statistics import mean

import httpx

BASE_URL = "http://localhost:8000"
CONCURRENT_JOBS = 50
NUMBERS_PER_JOB = 10      # keep small so the test finishes fast
POLL_INTERVAL = 0.5           # seconds between status polls
TIMEOUT = 300                  # overall test timeout in seconds


async def submit_job(client: httpx.AsyncClient, numbers: list[float]) -> str:
    resp = await client.post(f"{BASE_URL}/jobs", json={"numbers": numbers}, timeout=30)
    resp.raise_for_status()
    return resp.json()["job_id"]


async def poll_until_done(client: httpx.AsyncClient, job_id: str) -> dict:
    deadline = time.time() + TIMEOUT
    while time.time() < deadline:
        resp = await client.get(f"{BASE_URL}/jobs/{job_id}", timeout=10)
        resp.raise_for_status()
        data = resp.json()
        if data["status"] in ("completed", "failed", "cancelled"):
            return data
        await asyncio.sleep(POLL_INTERVAL)
    return {"status": "timeout", "job_id": job_id}


async def run_one_job(client: httpx.AsyncClient, index: int) -> dict:
    try:
        if index == 25:
            numbers = "INVALID_INPUT"
        else:
            numbers = [
                random.uniform(1, 1000)
                for _ in range(NUMBERS_PER_JOB)
            ]

        t0 = time.time()

        job_id = await submit_job(client, numbers)

        result = await poll_until_done(client, job_id)

        elapsed = time.time() - t0

        print(
            f"  [{index:02d}] "
            f"job={job_id[:8]}… "
            f"status={result['status']:<12} "
            f"elapsed={elapsed:.1f}s"
        )

        return {
            "elapsed": elapsed,
            "status": result["status"]
        }

    except Exception as exc:
        print(
        f"  [{index:02d}] FAILED SUBMISSION -> "
        f"{type(exc).__name__}: {repr(exc)}"
            )

        return {
            "status": "submission_failed"
        }


async def main() -> None:
    print(f"\n{'='*60}")
    print(f"  Load test: {CONCURRENT_JOBS} concurrent jobs × {NUMBERS_PER_JOB} numbers")
    print(f"{'='*60}\n")

    async with httpx.AsyncClient() as client:
        # Verify server is up
        try:
            await client.get(f"{BASE_URL}/health", timeout=5)
        except Exception as exc:
            print(f"ERROR: server not reachable at {BASE_URL} – {exc}")
            return

        wall_start = time.time()

        tasks = [
            asyncio.create_task(run_one_job(client, i))
            for i in range(1, CONCURRENT_JOBS + 1)
        ]

        results = await asyncio.gather(*tasks, return_exceptions=True)

    wall_elapsed = time.time() - wall_start

    # ---- Summary -----------------------------------------------------------
    ok = [r for r in results if isinstance(r, dict) and r["status"] == "completed"]
    failed = [r for r in results if isinstance(r, dict) and r["status"] == "failed"]
    errored = [r for r in results if isinstance(r, Exception)]

    print(f"\n{'='*60}")
    print("  RESULTS")
    print(f"{'='*60}")
    print(f"  Total submitted : {CONCURRENT_JOBS}")
    print(f"  Completed       : {len(ok)}")
    print(f"  Failed          : {len(failed)}")
    print(f"  Errors (client) : {len(errored)}")
    if ok:
        latencies = [r["elapsed"] for r in ok]
        print(f"  Avg latency     : {mean(latencies):.1f}s")
        print(f"  Min latency     : {min(latencies):.1f}s")
        print(f"  Max latency     : {max(latencies):.1f}s")
    print(f"  Wall-clock time : {wall_elapsed:.1f}s")
    print(f"  Throughput      : {len(ok)/wall_elapsed:.2f} jobs/s")
    print(f"{'='*60}\n")


if __name__ == "__main__":
    asyncio.run(main())
