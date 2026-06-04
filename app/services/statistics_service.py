"""
Statistics computation, performed chunk-by-chunk so we can:
  - report incremental progress
  - cooperatively check for cancellation
  - simulate long-running CPU work

We accumulate sums incrementally (single pass for mean/std/min/max),
and collect values for an exact median at the end.

Returns an async generator yielding (progress, partial_state) so the worker
controls DB writes / websocket broadcasts and cancellation checks.
"""
import math
import statistics
from typing import AsyncGenerator

from app.config import settings


def _chunk(seq: list[float], size: int):
    for i in range(0, len(seq), size):
        yield seq[i : i + size]


async def compute_statistics_streamed(
    numbers: list[float],
    sleep_fn,
) -> AsyncGenerator[tuple[int, dict | None], None]:
    """
    Yields (progress_percent, result_or_None).
    Final yield contains progress=100 and the full result dict.

    `sleep_fn` is injected (await sleep_fn(seconds)) so the worker can
    interleave cancellation checks during the simulated delay.
    """
    chunk_size = settings.job_chunk_size
    total = len(numbers)
    chunks = list(_chunk(numbers, chunk_size))
    n_chunks = len(chunks)

    count = 0
    running_sum = 0.0
    running_sq_sum = 0.0
    running_min = math.inf
    running_max = -math.inf

    for idx, chunk in enumerate(chunks, start=1):
        # Simulate meaningful long-running work per chunk.
        await sleep_fn(settings.chunk_delay_seconds)

        for x in chunk:
            running_sum += x
            running_sq_sum += x * x
            if x < running_min:
                running_min = x
            if x > running_max:
                running_max = x
        count += len(chunk)

        progress = int((idx / n_chunks) * 100)
        # Emit intermediate progress (no result yet).
        if idx < n_chunks:
            yield progress, None

    # Final exact computation
    mean = running_sum / count
    # population variance via E[x^2] - E[x]^2 (clamp tiny negatives)
    variance = max(running_sq_sum / count - mean * mean, 0.0)
    std_dev = math.sqrt(variance)
    median = float(statistics.median(numbers))

    result = {
        "mean": round(mean, 6),
        "median": round(median, 6),
        "std_dev": round(std_dev, 6),
        "min": float(running_min),
        "max": float(running_max),
    }
    yield 100, result