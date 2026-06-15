from pydantic import BaseModel, Field
from typing import Optional, Any
from datetime import datetime
from app.models.job import JobStatus


class TaskDefinition(BaseModel):
    name: str = Field(..., description="Unique task name within the job")
    command: str = Field(..., description="Command or handler identifier to execute")
    args: Optional[dict[str, Any]] = Field(default=None, description="Arguments passed to the command")
    dependencies: list[str] = Field(default_factory=list, description="Names of tasks this task depends on")
    max_retries: int = Field(default=3, ge=0, le=10)


class JobSubmitRequest(BaseModel):
    name: str = Field(..., min_length=1, max_length=255)
    description: Optional[str] = None
    tasks: list[TaskDefinition] = Field(..., min_length=1)
    meta: Optional[dict[str, Any]] = None

    model_config = {
        "json_schema_extra": {
            "example": {
                "name": "data-pipeline-2024",
                "description": "ETL pipeline for daily data ingestion",
                "tasks": [
                    {"name": "extract", "command": "extract_data", "args": {"source": "s3://bucket/data"}},
                    {"name": "transform", "command": "transform_data", "dependencies": ["extract"]},
                    {"name": "load", "command": "load_data", "dependencies": ["transform"]},
                    {"name": "notify", "command": "send_notification", "dependencies": ["load"]},
                ],
            }
        }
    }


class TaskResponse(BaseModel):
    id: str
    name: str
    command: str
    args: Optional[dict[str, Any]]
    dependencies: list[str]
    status: str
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


class JobResponse(BaseModel):
    id: str
    name: str
    description: Optional[str]
    status: JobStatus
    meta: Optional[dict[str, Any]]
    created_at: datetime
    updated_at: datetime
    tasks: list[TaskResponse] = []

    model_config = {"from_attributes": True}


class JobSummary(BaseModel):
    id: str
    name: str
    status: JobStatus
    created_at: datetime
    updated_at: datetime
    task_count: int = 0
    completed_count: int = 0
    failed_count: int = 0

    model_config = {"from_attributes": True}
