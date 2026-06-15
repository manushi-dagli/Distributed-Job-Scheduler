"""
Worker process: consumes tasks from RabbitMQ, executes them, and reports results.
Sends periodic heartbeats to Redis so the scheduler can detect crashes.
"""
import asyncio
import json
import logging
import os
import uuid
from datetime import datetime, timedelta, timezone

import aio_pika
import redis.asyncio as aioredis

from app.core.config import get_settings
from app.core.database import AsyncSessionLocal
from app.core.rabbitmq import get_connection, declare_queues, publish_result
from app.core.redis_client import get_redis
from app.models.task import Task, TaskStatus
from app.worker.executor import execute_command
from sqlalchemy import select

logger = logging.getLogger(__name__)
settings = get_settings()

WORKER_ID = f"worker-{os.getpid()}-{uuid.uuid4().hex[:8]}"


async def send_heartbeat(redis: aioredis.Redis, task_id: str) -> None:
    key = f"heartbeat:{task_id}"
    await redis.set(key, WORKER_ID, ex=settings.WORKER_TIMEOUT_SECONDS)


async def heartbeat_loop(redis: aioredis.Redis, task_id: str, stop_event: asyncio.Event) -> None:
    while not stop_event.is_set():
        try:
            await send_heartbeat(redis, task_id)
            # Update DB heartbeat timestamp
            async with AsyncSessionLocal() as session:
                result = await session.execute(select(Task).where(Task.id == task_id))
                task = result.scalar_one_or_none()
                if task:
                    task.last_heartbeat = datetime.now(timezone.utc)
                    await session.commit()
        except Exception:
            logger.exception("Heartbeat failed for task %s", task_id)
        await asyncio.sleep(settings.TASK_HEARTBEAT_INTERVAL)


async def process_message(message: aio_pika.IncomingMessage) -> None:
    async with message.process(requeue=False):
        payload = json.loads(message.body.decode())
        task_id = payload["task_id"]
        job_id = payload["job_id"]
        command = payload["command"]
        args = payload.get("args", {})

        logger.info("[%s] Received task %s (%s)", WORKER_ID, task_id, command)

        redis = await get_redis()
        stop_event = asyncio.Event()
        heartbeat_task = asyncio.create_task(
            heartbeat_loop(redis, task_id, stop_event)
        )

        try:
            # Mark task as RUNNING
            async with AsyncSessionLocal() as session:
                result = await session.execute(select(Task).where(Task.id == task_id))
                task = result.scalar_one_or_none()
                if not task:
                    logger.error("Task %s not found in DB", task_id)
                    return
                if task.status != TaskStatus.RUNNING:
                    logger.warning("Task %s not in RUNNING state (%s), skipping", task_id, task.status)
                    return
                task.worker_id = WORKER_ID
                task.started_at = datetime.now(timezone.utc)
                task.last_heartbeat = datetime.now(timezone.utc)
                await session.commit()

            # Execute
            output, error = await execute_command(command, args)

            # Record result
            now = datetime.now(timezone.utc)
            async with AsyncSessionLocal() as session:
                result = await session.execute(select(Task).where(Task.id == task_id))
                task = result.scalar_one_or_none()
                if task:
                    if error:
                        if task.retry_count < task.max_retries:
                            task.retry_count += 1
                            task.status = TaskStatus.PENDING  # scheduler will re-dispatch
                            task.error = error
                            delay = min(
                                settings.RETRY_BACKOFF_BASE ** task.retry_count,
                                settings.RETRY_BACKOFF_MAX,
                            )
                            logger.warning(
                                "Task %s failed (attempt %d/%d), retrying in %ds",
                                task_id, task.retry_count, task.max_retries, delay,
                            )
                            task.retry_after = now + timedelta(seconds=delay)
                        else:
                            task.status = TaskStatus.FAILED
                            task.error = error
                            task.completed_at = now
                            logger.error("Task %s permanently FAILED", task_id)
                    else:
                        task.status = TaskStatus.SUCCEEDED
                        task.result = output
                        task.completed_at = now
                        logger.info("Task %s SUCCEEDED", task_id)

                    task.updated_at = now
                    await session.commit()

            await publish_result({
                "task_id": task_id,
                "job_id": job_id,
                "status": task.status.value if task else "UNKNOWN",
                "worker_id": WORKER_ID,
            })

        except Exception as exc:
            logger.exception("Unexpected error processing task %s", task_id)
            now = datetime.now(timezone.utc)
            async with AsyncSessionLocal() as session:
                result = await session.execute(select(Task).where(Task.id == task_id))
                task = result.scalar_one_or_none()
                if task:
                    if task.retry_count < task.max_retries:
                        task.retry_count += 1
                        delay = min(
                            settings.RETRY_BACKOFF_BASE ** task.retry_count,
                            settings.RETRY_BACKOFF_MAX,
                        )
                        task.retry_after = now + timedelta(seconds=delay)
                        task.status = TaskStatus.PENDING
                        task.error = str(exc)
                        task.worker_id = None
                        logger.warning(
                            "Task %s unexpected error, retrying in %ds (attempt %d/%d)",
                            task_id, delay, task.retry_count, task.max_retries,
                        )
                    else:
                        task.status = TaskStatus.FAILED
                        task.error = str(exc)
                        task.completed_at = now
                        logger.error("Task %s permanently FAILED after unexpected error", task_id)
                    task.updated_at = now
                    await session.commit()
        finally:
            stop_event.set()
            heartbeat_task.cancel()
            try:
                await heartbeat_task
            except asyncio.CancelledError:
                pass
            await redis.delete(f"heartbeat:{task_id}")


async def run_worker() -> None:
    logger.info("Worker %s starting", WORKER_ID)
    connection = await get_connection()
    channel = await connection.channel()
    await channel.set_qos(prefetch_count=1)
    await declare_queues(channel)

    queue = await channel.get_queue(settings.TASK_QUEUE_NAME)
    logger.info("Worker %s listening on queue '%s'", WORKER_ID, settings.TASK_QUEUE_NAME)

    async with queue.iterator() as queue_iter:
        async for message in queue_iter:
            await process_message(message)
