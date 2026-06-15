import redis.asyncio as aioredis
from app.core.config import get_settings
from contextlib import asynccontextmanager

settings = get_settings()

_redis_pool: aioredis.Redis | None = None


async def get_redis() -> aioredis.Redis:
    global _redis_pool
    if _redis_pool is None:
        _redis_pool = aioredis.from_url(
            settings.REDIS_URL,
            encoding="utf-8",
            decode_responses=True,
        )
    return _redis_pool


async def close_redis() -> None:
    global _redis_pool
    if _redis_pool:
        await _redis_pool.aclose()
        _redis_pool = None


@asynccontextmanager
async def acquire_lock(redis: aioredis.Redis, key: str, timeout: int = None):
    """Distributed lock using Redis SET NX EX."""
    lock_key = f"lock:{key}"
    timeout = timeout or settings.LOCK_TIMEOUT_SECONDS
    acquired = await redis.set(lock_key, "1", nx=True, ex=timeout)
    try:
        yield acquired
    finally:
        if acquired:
            await redis.delete(lock_key)
