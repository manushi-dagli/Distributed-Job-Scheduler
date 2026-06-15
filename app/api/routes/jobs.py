import uuid
from datetime import datetime, timezone
from fastapi import APIRouter, Depends, HTTPException, status
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import select, func

from app.core.database import get_db
from app.models.job import Job, JobStatus
from app.models.task import Task, TaskStatus
from app.schemas.job import JobSubmitRequest, JobResponse, JobSummary, TaskResponse as TR
from app.services.dag import validate_and_sort, DAGValidationError

router = APIRouter(prefix="/jobs", tags=["Jobs"])


@router.post("/", response_model=JobResponse, status_code=status.HTTP_201_CREATED)
async def submit_job(payload: JobSubmitRequest, db: AsyncSession = Depends(get_db)):
    """Submit a new job with a task DAG. The scheduler will begin dispatching immediately."""
    try:
        topo_order = validate_and_sort(payload.tasks)
    except DAGValidationError as exc:
        raise HTTPException(status_code=status.HTTP_422_UNPROCESSABLE_ENTITY, detail=str(exc))

    job = Job(
        id=str(uuid.uuid4()),
        name=payload.name,
        description=payload.description,
        status=JobStatus.PENDING,
        meta=payload.meta,
    )
    db.add(job)
    await db.flush()

    # Build a name→id map so dependencies can be stored as IDs
    task_name_to_id: dict[str, str] = {}
    task_def_map = {t.name: t for t in payload.tasks}

    for name in topo_order:
        task_def = task_def_map[name]
        task_id = str(uuid.uuid4())
        task_name_to_id[name] = task_id

        dep_ids = [task_name_to_id[dep] for dep in task_def.dependencies]
        task = Task(
            id=task_id,
            job_id=job.id,
            name=task_def.name,
            command=task_def.command,
            args=task_def.args,
            dependencies=dep_ids,
            max_retries=task_def.max_retries,
            status=TaskStatus.PENDING,
        )
        db.add(task)

    await db.flush()
    await db.refresh(job)

    tasks_result = await db.execute(select(Task).where(Task.job_id == job.id))
    tasks = tasks_result.scalars().all()

    return _build_job_response(job, tasks)


@router.get("/", response_model=list[JobSummary])
async def list_jobs(
    status: JobStatus | None = None,
    limit: int = 50,
    offset: int = 0,
    db: AsyncSession = Depends(get_db),
):
    """List all jobs with optional status filter."""
    query = select(Job)
    if status:
        query = query.where(Job.status == status)
    query = query.order_by(Job.created_at.desc()).limit(limit).offset(offset)
    result = await db.execute(query)
    jobs = result.scalars().all()

    summaries = []
    for job in jobs:
        tasks_result = await db.execute(select(Task).where(Task.job_id == job.id))
        tasks = tasks_result.scalars().all()
        summaries.append(JobSummary(
            id=job.id,
            name=job.name,
            status=job.status,
            created_at=job.created_at,
            updated_at=job.updated_at,
            task_count=len(tasks),
            completed_count=sum(1 for t in tasks if t.status == TaskStatus.SUCCEEDED),
            failed_count=sum(1 for t in tasks if t.status == TaskStatus.FAILED),
        ))
    return summaries


@router.get("/{job_id}", response_model=JobResponse)
async def get_job(job_id: str, db: AsyncSession = Depends(get_db)):
    """Get full details of a job including all its tasks."""
    job = await _get_job_or_404(job_id, db)
    tasks_result = await db.execute(select(Task).where(Task.job_id == job_id))
    tasks = tasks_result.scalars().all()
    return _build_job_response(job, tasks)


@router.delete("/{job_id}", status_code=status.HTTP_204_NO_CONTENT)
async def delete_job(job_id: str, db: AsyncSession = Depends(get_db)):
    """Delete a job and all its tasks. Only allowed for terminal-state jobs."""
    job = await _get_job_or_404(job_id, db)
    if job.status in (JobStatus.RUNNING, JobStatus.PENDING):
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail="Cannot delete a job that is PENDING or RUNNING. Cancel it first.",
        )
    await db.delete(job)


async def _get_job_or_404(job_id: str, db: AsyncSession) -> Job:
    result = await db.execute(select(Job).where(Job.id == job_id))
    job = result.scalar_one_or_none()
    if not job:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Job not found")
    return job


def _build_job_response(job: Job, tasks: list[Task]) -> JobResponse:
    return JobResponse(
        id=job.id,
        name=job.name,
        description=job.description,
        status=job.status,
        meta=job.meta,
        created_at=job.created_at,
        updated_at=job.updated_at,
        tasks=[
            TR(
                id=t.id,
                name=t.name,
                command=t.command,
                args=t.args,
                dependencies=t.dependencies or [],
                status=t.status,
                retry_count=t.retry_count,
                max_retries=t.max_retries,
                worker_id=t.worker_id,
                result=t.result,
                error=t.error,
                created_at=t.created_at,
                updated_at=t.updated_at,
                started_at=t.started_at,
                completed_at=t.completed_at,
            )
            for t in tasks
        ],
    )
