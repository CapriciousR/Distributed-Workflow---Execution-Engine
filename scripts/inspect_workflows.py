from sqlalchemy.orm import selectinload

from app.db.models import Workflow
from app.db.sync_db import get_sync_db

with get_sync_db() as db:
    # read all workflows and their associated tasks
    workflows = db.query(Workflow).options(selectinload(Workflow.tasks)).all()

    print("Workflows and their associated tasks:")
    for workflow in workflows:
        print(f" - Workflow ID: {workflow.id}")
        for task in workflow.tasks:
            print(f"   - Task ID: {task.id}, Task Name: {task.task_name}, Task Status: {task.status}, Task Depends On: {task.depends_on}, Task Updated At: {task.updated_at}, Task Execution Count: {task.execution_count}")