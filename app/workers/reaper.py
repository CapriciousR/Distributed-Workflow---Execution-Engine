import logging
import os
import sys
import time
from datetime import UTC, datetime, timedelta

import redis
import requests
from sqlalchemy import select, update

from app.db.models import Task
from app.db.sync_db import get_sync_db

logging.basicConfig(
    stream=sys.stdout,
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("reaper")

redis_client = redis.Redis(host=os.getenv("REDIS_HOST", "localhost"), port=int(os.getenv("REDIS_PORT", "6379")), decode_responses=True, health_check_interval=30)
API_URL = os.getenv("API_URL", "http://127.0.0.1:8000")

def sweep_zombies(db):
    stmt = select(Task).where(Task.status == "RUNNING")
    running_tasks = db.execute(stmt).scalars().all()
    affected_workflows = set()

    for task in running_tasks:
        lease_key = f"lease:task:{task.id}"
        
        if not redis_client.exists(lease_key):
            affected_workflows.add(task.workflow_id)
            if task.retry_count < task.max_retries:
                logger.warning(f"Task {task.id} lost heartbeat. Retrying ({task.retry_count + 1}/{task.max_retries}).")
                task.retry_count += 1
                task.status = "PENDING"
            else:
                logger.error(f"Task {task.id} exhausted retries. Failing task.")
                task.status = "FAILED"

    return affected_workflows


def sweep_orphans(db):
    cutoff_time = datetime.now(UTC) - timedelta(minutes=5)
    
    stmt = (
        update(Task)
        .where(Task.status == "QUEUED")  # Only target lost transit tasks
        .where(Task.updated_at < cutoff_time)
        .values(status="PENDING")
        .returning(Task.workflow_id, Task.id, Task.task_name)
    )
    
    reclaimed = db.execute(stmt).fetchall()
    affected_workflows = set()
    
    for workflow_id, task_id, task_name in reclaimed:
        logger.warning(f"Reclaimed stuck task: {task_name} (ID: {task_id}) back to PENDING.")
        affected_workflows.add(workflow_id)

    return affected_workflows


def run_reaper():
    logger.info("Reaper started. Scanning for zombies and orphans...")
    while True:
        workflows_to_trigger = set()

        try:
            # The begin() block handles the commit for both sweeps at once
            with get_sync_db() as db:
                workflows_to_trigger.update(sweep_zombies(db))
                workflows_to_trigger.update(sweep_orphans(db))
        except Exception as e:  # noqa: BLE001 - keep reaper loop alive on transient errors
            logger.error(f"Reaper loop encountered an error: {e}")

        for wf_id in workflows_to_trigger:
            try:
                logger.info(f"Pinging scheduler for recovered workflow {wf_id}")
                requests.post(f"{API_URL}/workflows/{wf_id}/schedule")
            except Exception as e:  # noqa: BLE001 - keep reaper loop alive on scheduler errors
                logger.error(f"Failed to tick scheduler for workflow {wf_id}: {e}")
            
        time.sleep(30)



if __name__ == "__main__":
    run_reaper()