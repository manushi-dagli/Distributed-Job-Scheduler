import uuid
import enum
from datetime import datetime, timezone
from sqlalchemy import (
    Column, String, Integer, DateTime, JSON, Enum as SAEnum,
    Text, ForeignKey, ARRAY
)
from sqlalchemy.orm import relationship
from app.core.database import Base


class TaskStatus(str, enum.Enum):
    PENDING = "PENDING"       # waiting for dependencies to complete
    READY = "READY"           # all dependencies satisfied, ready to dispatch
    RUNNING = "RUNNING"       # dispatched to a worker, currently executing
    SUCCEEDED = "SUCCEEDED"   # completed successfully
    FAILED = "FAILED"         # exhausted all retries
    RETRYING = "RETRYING"     # failed but scheduled for retry
    CANCELLED = "CANCELLED"   # cancelled due to upstream failure propagation


class Task(Base):
    __tablename__ = "tasks"

    id = Column(String, primary_key=True, default=lambda: str(uuid.uuid4()))
    job_id = Column(String, ForeignKey("jobs.id", ondelete="CASCADE"), nullable=False, index=True)
    name = Column(String(255), nullable=False)
    command = Column(String(1024), nullable=False)
    args = Column(JSON, nullable=True)               # extra arguments / payload for the command
    dependencies = Column(ARRAY(String), nullable=False, default=list)

    status = Column(SAEnum(TaskStatus), nullable=False, default=TaskStatus.PENDING, index=True)
    retry_count = Column(Integer, nullable=False, default=0)
    max_retries = Column(Integer, nullable=False, default=3)
    retry_after = Column(DateTime(timezone=True), nullable=True)  # next allowed retry time

    worker_id = Column(String(255), nullable=True)
    last_heartbeat = Column(DateTime(timezone=True), nullable=True)

    result = Column(JSON, nullable=True)
    error = Column(Text, nullable=True)

    created_at = Column(DateTime(timezone=True), default=lambda: datetime.now(timezone.utc))
    updated_at = Column(DateTime(timezone=True), default=lambda: datetime.now(timezone.utc),
                        onupdate=lambda: datetime.now(timezone.utc))
    started_at = Column(DateTime(timezone=True), nullable=True)
    completed_at = Column(DateTime(timezone=True), nullable=True)

    job = relationship("Job", back_populates="tasks")
