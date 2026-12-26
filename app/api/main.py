import logging
import sys
from contextlib import asynccontextmanager
from typing import Annotated

from fastapi import Depends, FastAPI, HTTPException, status
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import selectinload

from app.api.schemas import TaskResponse, WorkflowCreate, WorkflowResponse
from app.api.task_scheduler import evaluate_and_queue_tasks
from app.api.task_scheduler import router as task_scheduler_router
from app.db.async_db import get_async_db
from app.db.models import Task, Workflow

# Unbuffered logger for Docker stdout
logging.basicConfig(
    stream=sys.stdout,
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("api_main")

@asynccontextmanager
async def lifespan(app: FastAPI):
    logger.info("Starting API application...")
    yield  # --- App runs and handles requests here ---

    # --- Shutdown: Cleanup logic (if any) goes here ---
    logger.info("Shutting down API application...")


app = FastAPI(lifespan=lifespan)
app.include_router(task_scheduler_router)


@app.post("/workflows", response_model=WorkflowResponse, status_code=status.HTTP_201_CREATED)
async def create_workflow_from_file(
    payload: WorkflowCreate,
    db: Annotated[AsyncSession, Depends(get_async_db)],
):
    logger.info(f"Received request to create new workflow with {len(payload.tasks)} tasks.")
    
    new_workflow = Workflow()

    for task_data in payload.tasks:
        new_task = Task(
            task_name=task_data.task_name,
            depends_on=task_data.depends_on,
            max_retries=task_data.max_retries
        )
        new_workflow.tasks.append(new_task)

    db.add(new_workflow)
    await db.flush()
    await db.refresh(new_workflow, attribute_names=["tasks"])
    await db.commit() 
    
    logger.info(f"Successfully committed Workflow {new_workflow.id} to DB. Triggering initial schedule...")

    try:
        await evaluate_and_queue_tasks(new_workflow.id, db)
    except Exception as e:  # noqa: BLE001
        logger.error(f"Workflow {new_workflow.id} created, but initial scheduling failed: {e}")
        # Not raising HTTP exception here because the workflow *was* successfully created.
        # The reaper will pick up these orphans, or the user can manually trigger the schedule endpoint.
    
    stmt = (
        select(Workflow)
        .options(selectinload(Workflow.tasks))
        .where(Workflow.id == new_workflow.id)
        .execution_options(populate_existing=True)
    )
    fresh_workflow = (await db.execute(stmt)).scalar_one()

    return fresh_workflow


@app.get("/workflows", response_model=list[WorkflowResponse])
async def list_workflows(
    db: Annotated[AsyncSession, Depends(get_async_db)],
):
    stmt = (
        select(Workflow)
        .options(selectinload(Workflow.tasks))
        .order_by(Workflow.id.desc())
    )
    workflows = (await db.execute(stmt)).scalars().all()

    return workflows


@app.get("/workflows/{workflow_id}", response_model=WorkflowResponse)
async def get_workflow(
    workflow_id: int,
    db: Annotated[AsyncSession, Depends(get_async_db)],
):
    stmt = (
        select(Workflow)
        .options(selectinload(Workflow.tasks))
        .where(Workflow.id == workflow_id)
    )
    workflow = (await db.execute(stmt)).scalar_one_or_none()

    if not workflow:
        logger.warning(f"Workflow lookup rejected: Workflow {workflow_id} not found.")
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Workflow {workflow_id} not found"
        )

    return workflow


@app.patch("/workflows/{task_id}/update_status", response_model=TaskResponse)
async def update_task_status(
    task_id: int,
    new_status: str,
    db: Annotated[AsyncSession, Depends(get_async_db)],
):
    task = await db.get(Task, task_id)
    
    if not task:
        logger.warning(f"Status update rejected: Task {task_id} not found.")
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Task not found")
    
    old_status = task.status
    task.status = new_status
    
    await db.commit()
    await db.refresh(task)
    
    logger.info(f"Task {task_id} status updated: {old_status} -> {new_status}")
    
    return task