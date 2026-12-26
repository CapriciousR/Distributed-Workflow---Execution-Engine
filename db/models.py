from datetime import datetime
from typing import List, Dict, Any
from sqlalchemy import String, ForeignKey, DateTime, func
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column, relationship
from db.base import Base

class Workflow(Base):
    __tablename__ = "workflows"

    id: Mapped[int] = mapped_column(primary_key=True, index=True)
    status: Mapped[str] = mapped_column(String(50), index=True, nullable=False, default="PENDING")
    created_at: Mapped[datetime] = mapped_column(server_default=func.now())

    # One-to-Many relationship with Task
    tasks: Mapped[List["Task"]] = relationship(back_populates="workflow", cascade="all, delete-orphan")

    def __repr__(self) -> str:
        return f"<Workflow(id={self.id}, status='{self.status}', created_at='{self.created_at}')>"


class Task(Base):
    __tablename__ = "tasks"

    id: Mapped[int] = mapped_column(primary_key=True, index=True)
    task_name: Mapped[str] = mapped_column(String(100), nullable=False)
    workflow_id: Mapped[int] = mapped_column(ForeignKey("workflows.id"), nullable=False, index=True)
    status: Mapped[str] = mapped_column(String(50), index=True, nullable=False, default="PENDING")
    depends_on: Mapped[List[str]] = mapped_column(JSONB,default=list,server_default='[]',nullable=False) 
    output_uri: Mapped[str | None] = mapped_column(String(255), nullable=True)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), onupdate=func.now())
    execution_count: Mapped[int] = mapped_column(default=0, nullable=False)
    max_retries: Mapped[int] = mapped_column(default=3, nullable=False)
    retry_count: Mapped[int] = mapped_column(default=0, nullable=False)


    workflow: Mapped["Workflow"] = relationship(back_populates="tasks")

    def __repr__(self) -> str:
        return f"<Task(id={self.id}, workflow_id={self.workflow_id}, status='{self.status}', depends_on='{self.depends_on}')>"