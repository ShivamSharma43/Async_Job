"""
Centralized configuration loaded from environment variables.

We use pydantic-settings so config is validated, typed, and never hardcoded.
Every tunable knob (workers, retries, chunk size) lives here.
"""
from functools import lru_cache
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8")

    # asyncpg async driver URL
    database_url: str = "postgresql+asyncpg://postgres:postgres@localhost:5432/jobsdb"

    # Worker pool concurrency
    max_workers: int = 5

    # Max automatic retries for unexpected failures / crash recovery
    max_retries: int = 3

    # How many numbers per processing chunk (drives progress granularity)
    job_chunk_size: int = 10_000

    # Simulated per-chunk work duration to make async meaningful
    chunk_delay_seconds: float = 1.0

    # Validation guardrail
    max_input_size: int = 10_000_000


@lru_cache
def get_settings() -> Settings:
    return Settings()


settings = get_settings()