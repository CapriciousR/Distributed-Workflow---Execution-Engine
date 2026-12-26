import logging
import os
from collections.abc import Iterable
from typing import Annotated

import redis.asyncio as redis
from fastapi import APIRouter, Depends, HTTPException, status
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.db.async_db import get_async_db
from app.db.models import Task, Workflow

# Set up the logger for this module
logger = logging.getLogger("scheduler")

router = APIRouter(prefix="/workflows", tags=["Execution"])
redis_client = redis.Redis(host=os.getenv("REDIS_HOST", "localhost"), port=int(os.getenv("REDIS_PORT", "6379")), decode_responses=True)


def compute_workflow_status(statuses: Iterable[str]) -> str:
    """Derive the aggregate workflow status from its task statuses."""
    status_set = set(statuses)
    if "QUEUED" in status_set or "RUNNING" in status_set:
        return "RUNNING"
    if not ({"PENDING", "QUEUED", "RUNNING"} & status_set):
        if status_set == {"COMPLETED"}:
            return "COMPLETED"
        if "FAILED" in status_set or "SKIPPED" in status_set:
            return "FAILED"
    return "PENDING"

@router.post("/{workflow_id}/schedule", status_code=status.HTTP_202_ACCEPTED)
async def schedule_workflow(workflow_id: int, db: Annotated[AsyncSession, Depends(get_async_db)]):
    logger.info(f"Evaluating scheduling for workflow {workflow_id}")
    return await evaluate_and_queue_tasks(workflow_id, db)


async def evaluate_and_queue_tasks(workflow_id: int, db: AsyncSession):
    # Lock the parent workflow row first to prevent deadlocks across concurrent runs.
    wf_stmt = select(Workflow).where(Workflow.id == workflow_id).with_for_update()
    workflow = (await db.execute(wf_stmt)).scalar_one_or_none()

    stmt = select(Task).where(Task.workflow_id == workflow_id).with_for_update()  
    tasks = (await db.execute(stmt)).scalars().all()
    
    if not tasks:
        logger.warning(f"Failed to schedule: No tasks found for workflow {workflow_id}")
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=f"No tasks found for workflow {workflow_id}")

    task_map = {t.task_name: t for t in tasks}
    state_changed = False
    queued_tasks = []
    skipped_tasks = []
    queued_task_ids = []

    for task in tasks:
        if task.status != "PENDING":
            continue  

        dep_statuses = [
            task_map[dep_name].status
            for dep_name in task.depends_on
            if dep_name in task_map
        ]

        if "FAILED" in dep_statuses or "SKIPPED" in dep_statuses:
            task.status = "SKIPPED"
            state_changed = True
            skipped_tasks.append(task.task_name)
            logger.warning(f"Workflow {workflow_id}: Task '{task.task_name}' SKIPPED due to upstream failure.")
            continue

        if all(status == "COMPLETED" for status in dep_statuses):
            task.status = "QUEUED"  
            state_changed = True
            queued_tasks.append(task.task_name)
            queued_task_ids.append(task.id)

    new_workflow_status = compute_workflow_status(t.status for t in tasks)
    if workflow is not None and workflow.status != new_workflow_status:
        logger.info(f"Workflow {workflow_id}: status updated {workflow.status} -> {new_workflow_status}")
        workflow.status = new_workflow_status
        state_changed = True

    if state_changed:
        await db.commit()
        logger.info(f"Workflow {workflow_id}: DB state committed. {len(queued_tasks)} queued, {len(skipped_tasks)} skipped.")

    # Redis push wrapped in a try/except to catch dropped connections
    for task_id in queued_task_ids:
        try:
            await redis_client.rpush("task_queue", task_id)
        except Exception as e:  # noqa: BLE001
            # If this hits, your database says QUEUED but Redis is empty. 
            # Your reaper's orphan sweep will have to clean this up later.
            logger.error(f"Workflow {workflow_id}: CRITICAL - Failed to push task {task_id} to Redis: {e}")

    return {
        "workflow_id": workflow_id,
        "workflow_status": new_workflow_status,
        "queued_tasks": queued_tasks,
        "skipped_tasks": skipped_tasks,
    }