"""
Scheduler service: runs as a background loop.
- Discovers tasks that have become READY (all dependencies succeeded)
- Dispatches READY tasks to RabbitMQ
- Detects crashed workers (missing heartbeat) and requeues or fails their tasks
- Updates Job-level status based on aggregated task states
"""
import asyncio
import logging
from datetime import datetime, timezone, timedelta

from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import get_settings
from app.core.database import AsyncSessionLocal
from app.core.rabbitmq import publish_task
from app.core.redis_client import get_redis
from app.models.job import Job, JobStatus
from app.models.task import Task, TaskStatus
from app.services.state_machine import is_terminal

logger = logging.getLogger(__name__)
settings = get_settings()


async def dispatch_ready_tasks(session: AsyncSession) -> None:
    """Find PENDING tasks whose dependencies are all SUCCEEDED, mark them READY, and enqueue."""
    # Load all non-terminal jobs
    active_jobs_result = await session.execute(
        select(Job).where(Job.status.in_([JobStatus.PENDING, JobStatus.RUNNING]))
    )
    active_jobs = active_jobs_result.scalars().all()

    for job in active_jobs:
        tasks_result = await session.execute(
            select(Task).where(Task.job_id == job.id)
        )
        tasks = tasks_result.scalars().all()

        succeeded_ids = {t.id for t in tasks if t.status == TaskStatus.SUCCEEDED}
        now = datetime.now(timezone.utc)

        # Promote PENDING tasks that have all dependencies satisfied and
        # whose retry backoff window (if any) has elapsed.
        for task in tasks:
            if task.status != TaskStatus.PENDING:
                continue
            if task.retry_after and task.retry_after > now:
                continue
            if all(dep_id in succeeded_ids for dep_id in (task.dependencies or [])):
                task.status = TaskStatus.READY
                task.retry_after = None
                task.updated_at = now
                logger.info("Task %s (%s) promoted to READY", task.id, task.name)

        await session.flush()

        # Enqueue all READY tasks
        ready_tasks = [t for t in tasks if t.status == TaskStatus.READY]
        for task in ready_tasks:
            await publish_task({
                "task_id": task.id,
                "job_id": task.job_id,
                "name": task.name,
                "command": task.command,
                "args": task.args or {},
            })
            task.status = TaskStatus.RUNNING
            task.updated_at = datetime.now(timezone.utc)
            logger.info("Task %s (%s) dispatched to queue", task.id, task.name)

        await session.flush()
        await _update_job_status(job, tasks, session)


async def recover_crashed_workers(session: AsyncSession) -> None:
    """
    Tasks in RUNNING state with an expired heartbeat are considered crashed.
    Re-queue them (up to max_retries) or mark FAILED.
    """
    now = datetime.now(timezone.utc)
    cutoff_seconds = settings.WORKER_TIMEOUT_SECONDS

    running_result = await session.execute(
        select(Task).where(Task.status == TaskStatus.RUNNING)
    )
    running_tasks = running_result.scalars().all()

    for task in running_tasks:
        if task.last_heartbeat is None:
            continue
        elapsed = (now - task.last_heartbeat).total_seconds()
        if elapsed < cutoff_seconds:
            continue

        logger.warning("Task %s missed heartbeat (%.0fs ago) — recovering", task.id, elapsed)
        task.worker_id = None
        task.last_heartbeat = None

        if task.retry_count < task.max_retries:
            task.retry_count += 1
            task.status = TaskStatus.PENDING  # re-enter dependency check
            task.error = f"Worker crash recovery (attempt {task.retry_count}/{task.max_retries})"
        else:
            task.status = TaskStatus.FAILED
            task.error = "Worker crash: max retries exhausted"
            task.completed_at = now
            logger.error("Task %s permanently failed after worker crashes", task.id)

        task.updated_at = now

    await session.flush()


async def propagate_failures(session: AsyncSession) -> None:
    """Cancel downstream tasks when an upstream task has permanently FAILED."""
    failed_result = await session.execute(
        select(Task).where(Task.status == TaskStatus.FAILED)
    )
    failed_tasks = failed_result.scalars().all()
    if not failed_tasks:
        return

    failed_ids = {t.id for t in failed_tasks}

    # Load all PENDING tasks in the same jobs
    job_ids = {t.job_id for t in failed_tasks}
    pending_result = await session.execute(
        select(Task).where(
            Task.job_id.in_(job_ids),
            Task.status.in_([TaskStatus.PENDING, TaskStatus.READY]),
        )
    )
    pending_tasks = pending_result.scalars().all()

    now = datetime.now(timezone.utc)
    for task in pending_tasks:
        if any(dep_id in failed_ids for dep_id in (task.dependencies or [])):
            task.status = TaskStatus.CANCELLED
            task.updated_at = now
            task.completed_at = now
            task.error = "Cancelled: upstream dependency failed"
            logger.info("Task %s cancelled due to upstream failure", task.id)

    await session.flush()

    # Refresh job statuses for every affected job within the same tick.
    for job_id in job_ids:
        job_result = await session.execute(select(Job).where(Job.id == job_id))
        job = job_result.scalar_one_or_none()
        if job:
            all_tasks_result = await session.execute(
                select(Task).where(Task.job_id == job_id)
            )
            await _update_job_status(job, all_tasks_result.scalars().all(), session)

    await session.flush()


async def _update_job_status(job: Job, tasks: list[Task], session: AsyncSession) -> None:
    statuses = {t.status for t in tasks}
    now = datetime.now(timezone.utc)

    if TaskStatus.FAILED in statuses and all(
        is_terminal(t.status) for t in tasks
    ):
        job.status = JobStatus.FAILED
    elif TaskStatus.CANCELLED in statuses and all(
        is_terminal(t.status) for t in tasks
    ):
        job.status = JobStatus.FAILED
    elif all(t.status == TaskStatus.SUCCEEDED for t in tasks):
        job.status = JobStatus.SUCCEEDED
    elif any(t.status == TaskStatus.RUNNING for t in tasks):
        job.status = JobStatus.RUNNING
    elif any(t.status in (TaskStatus.READY, TaskStatus.PENDING) for t in tasks):
        job.status = JobStatus.RUNNING

    job.updated_at = now


async def scheduler_loop() -> None:
    logger.info("Scheduler started, polling every %ds", settings.SCHEDULER_POLL_INTERVAL)
    while True:
        try:
            async with AsyncSessionLocal() as session:
                await dispatch_ready_tasks(session)
                await recover_crashed_workers(session)
                await propagate_failures(session)
                await session.commit()
        except Exception:
            logger.exception("Scheduler tick failed")
        await asyncio.sleep(settings.SCHEDULER_POLL_INTERVAL)
