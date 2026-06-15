from fastapi import APIRouter, Depends, HTTPException, status
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import select
from datetime import datetime, timezone

from app.core.database import get_db
from app.models.task import Task, TaskStatus
from app.schemas.task import TaskResponse, TaskHeartbeat

router = APIRouter(prefix="/tasks", tags=["Tasks"])


@router.get("/{task_id}", response_model=TaskResponse)
async def get_task(task_id: str, db: AsyncSession = Depends(get_db)):
    task = await _get_task_or_404(task_id, db)
    return task


@router.post("/{task_id}/heartbeat", status_code=status.HTTP_204_NO_CONTENT)
async def task_heartbeat(task_id: str, body: TaskHeartbeat, db: AsyncSession = Depends(get_db)):
    """Workers call this endpoint to signal liveness for a running task."""
    task = await _get_task_or_404(task_id, db)
    if task.status != TaskStatus.RUNNING:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=f"Task is not in RUNNING state (current: {task.status})",
        )
    task.last_heartbeat = datetime.now(timezone.utc)
    task.worker_id = body.worker_id


async def _get_task_or_404(task_id: str, db: AsyncSession) -> Task:
    result = await db.execute(select(Task).where(Task.id == task_id))
    task = result.scalar_one_or_none()
    if not task:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Task not found")
    return task
