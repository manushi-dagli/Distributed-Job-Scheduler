from pydantic import BaseModel
from typing import Optional, Any
from datetime import datetime
from app.models.task import TaskStatus


class TaskStatusUpdate(BaseModel):
    status: TaskStatus
    result: Optional[Any] = None
    error: Optional[str] = None
    worker_id: Optional[str] = None


class TaskHeartbeat(BaseModel):
    worker_id: str
    task_id: str


class TaskResponse(BaseModel):
    id: str
    job_id: str
    name: str
    command: str
    dependencies: list[str]
    status: TaskStatus
    retry_count: int
    max_retries: int
    worker_id: Optional[str]
    result: Optional[Any]
    error: Optional[str]
    created_at: datetime
    updated_at: datetime
    started_at: Optional[datetime]
    completed_at: Optional[datetime]

    model_config = {"from_attributes": True}
