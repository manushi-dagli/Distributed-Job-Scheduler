from pydantic_settings import BaseSettings, SettingsConfigDict
from functools import lru_cache


class Settings(BaseSettings):
    APP_NAME: str = "Distributed Job Scheduler"
    APP_VERSION: str = "1.0.0"
    DEBUG: bool = False

    # PostgreSQL
    DATABASE_URL: str = "postgresql+asyncpg://scheduler:scheduler@localhost:5432/scheduler_db"
    DATABASE_POOL_SIZE: int = 10
    DATABASE_MAX_OVERFLOW: int = 20

    # RabbitMQ
    RABBITMQ_URL: str = "amqp://guest:guest@localhost:5672/"
    TASK_QUEUE_NAME: str = "task_queue"
    RESULT_QUEUE_NAME: str = "result_queue"
    DEAD_LETTER_QUEUE_NAME: str = "dead_letter_queue"

    # Redis
    REDIS_URL: str = "redis://localhost:6379/0"
    LOCK_TIMEOUT_SECONDS: int = 30
    TASK_HEARTBEAT_INTERVAL: int = 15  # seconds worker sends heartbeat
    WORKER_TIMEOUT_SECONDS: int = 60   # seconds before a running task is considered crashed

    # Scheduler
    SCHEDULER_POLL_INTERVAL: int = 5   # seconds between scheduler ticks
    MAX_RETRIES_DEFAULT: int = 3
    RETRY_BACKOFF_BASE: int = 2        # exponential backoff base (seconds)
    RETRY_BACKOFF_MAX: int = 300       # cap retry delay at 5 minutes

    model_config = SettingsConfigDict(env_file=".env", case_sensitive=True)


@lru_cache()
def get_settings() -> Settings:
    return Settings()
