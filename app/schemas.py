"""
Pydantic request/response schemas.

Validation enforced here:
  - numbers must be a non-empty list
  - elements must be numbers (int/float)
  - max size = 10_000_000
"""
import uuid
from typing import Optional

from pydantic import BaseModel, Field, field_validator

from app.config import settings


class JobCreateRequest(BaseModel):
    numbers: list[float] = Field(..., description="List of numbers to summarize")

    @field_validator("numbers")
    @classmethod
    def validate_numbers(cls, v: list[float]) -> list[float]:
        if not isinstance(v, list):
            raise ValueError("numbers must be a list")
        if len(v) == 0:
            raise ValueError("numbers must not be empty")
        if len(v) > settings.max_input_size:
            raise ValueError(
                f"numbers exceeds max size of {settings.max_input_size}"
            )
        return v


class JobCreateResponse(BaseModel):
    job_id: uuid.UUID
    status: str


class StatisticsResult(BaseModel):
    mean: float
    median: float
    std_dev: float
    min: float
    max: float


class JobStatusResponse(BaseModel):
    job_id: uuid.UUID
    status: str
    progress: int
    retry_count: int
    result: Optional[dict] = None
    error: Optional[str] = None


class CancelResponse(BaseModel):
    job_id: uuid.UUID
    status: str