import logging
import os
import random
import sys
import threading
import time

import redis
import requests
from botocore.exceptions import ClientError
from redis.exceptions import ConnectionError, RedisError, TimeoutError
from sqlalchemy import select

from app.db.models import Task
from app.db.sync_db import get_sync_db  # Import your synchronous session maker here
from app.storage import StorageClient

logging.basicConfig(
    stream=sys.stdout,
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("worker")

# Initialize the synchronous Redis client
redis_client = redis.Redis(
    host=os.getenv('REDIS_HOST', 'localhost'), 
    port=int(os.getenv('REDIS_PORT', '6379')), 
    decode_responses=True,
    socket_keepalive=True,  # Forces OS-level TCP keepalives
    retry_on_timeout=True,   # Automatically retries dead connections
    socket_timeout=15
)

API_URL = os.getenv('API_URL', 'http://127.0.0.1:8000')
storage = StorageClient()

class TaskLease:
    def __init__(self, redis_client, task_id: int, ttl: int = 60):
        self.redis = redis_client
        self.task_id = task_id
        self.ttl = ttl
        self.lease_key = f"lease:task:{task_id}"
        self._stop_event = threading.Event()
        self._thread = None

    def __enter__(self):
        # Set initial lease
        self.redis.set(self.lease_key, "active", ex=self.ttl)
        # Start heartbeat thread
        self._thread = threading.Thread(target=self._heartbeat, daemon=True)
        self._thread.start()
        return self

    def _heartbeat(self):
        sleep_interval = self.ttl / 3  # Renew well before expiration
        while not self._stop_event.is_set():
            time.sleep(sleep_interval)
            if not self._stop_event.is_set():
                # Reset the expiration clock
                try:
                    self.redis.expire(self.lease_key, self.ttl)
                except (ConnectionError, TimeoutError, RedisError):
                    # Swallow the error. We will try again on the next loop iteration.
                    pass

    def __exit__(self, exc_type, exc_value, traceback):
        self._stop_event.set()
        if self._thread:
            self._thread.join(timeout=2)
        # Manually delete the lease since the task is definitively over
        try:
            self.redis.delete(self.lease_key)
        except (ConnectionError, TimeoutError, RedisError) as e:
            logger.warning(f"[Worker] Failed to delete lease {self.lease_key}: {e}. It will expire via TTL.")

def process_queue():
    logger.info("Worker started. Listening for tasks on 'task_queue'...")
    
    while True:
        # BRPOP blocks indefinitely (timeout=0) until an item is pushed.
        # Returns a tuple: (queue_name, value) or None if it times out (which it won't with 0).
        try:
            # Block for 5 seconds max, then loop.
            result = redis_client.brpop("task_queue", timeout=5)
        except (ConnectionError, TimeoutError, RedisError) as e:
            logger.warning(f"[Worker] Redis connection lost: {e}. Retrying in 3 seconds...")
            time.sleep(3)
            continue
        except Exception as e:  # noqa: BLE001 - keep worker loop alive on poll errors
            logger.error(f"[Worker] Unexpected error polling Redis: {e}")
            time.sleep(5)
            continue
        
        if not result:
            continue
            
        _, task_id_str = result
        task_id = int(task_id_str)
        
        logger.info(f"\n[Worker] Picked up Task ID {task_id}.")

        # 1. Acquire the lease BEFORE touching the database status
        with TaskLease(redis_client, task_id, ttl=60):
            
            with get_sync_db() as db:
                task = db.get(Task, task_id)
                
                if not task:
                    logger.error(f"[Worker] Error: Task ID {task_id} not found in database.")
                    continue

                task_workflow_id = task.workflow_id
                task_name = task.task_name
                
                if task.status != "QUEUED":
                    logger.warning(f"[Worker] Task {task_id} has invalid status '{task.status}'. Skipping.")
                    continue

                try:
                    dependency_uris = {}
                    if task.depends_on:
                        stmt = select(Task.task_name, Task.output_uri).where(Task.task_name.in_(task.depends_on),Task.workflow_id == task.workflow_id)
                        dependencies = db.execute(stmt).fetchall()
                        dependency_uris = {row.task_name: row.output_uri for row in dependencies}

                    dependency_data = {}
                    for dep_name, uri in dependency_uris.items():
                        if uri:
                            dependency_data[dep_name] = storage.download_task_output(uri)
                        else:
                            dependency_data[dep_name] = None
                            
                except ClientError as e:
                    logger.error(f"[Worker] Setup/Download failed for '{task.task_name}': {e}")
                    if task.retry_count < task.max_retries:
                        task.retry_count += 1
                        task.status = "PENDING"
                    else:
                        task.status = "FAILED"
                    continue # Exits the DB context manager, committing the new status

                # 2. Now that the lease exists and data is ready, mark it RUNNING
                task.status = "RUNNING"
            
            # Context manager commits the DB transaction here. The Reaper is safely blocked by the lease.

            logger.info(f"[Worker] Executing '{task_name}'...")
        
        # --- POISON PILL FOR TESTING ---
            if task_name == "crash_me":
                logger.error(f"[Worker] POISON PILL ENCOUNTERED! Simulating hard crash for task {task_id}.")
                import os
                os._exit(1) # Bypasses normal shutdown, mimicking a segfault/OOM killer
            # -------------------------------

            time.sleep(random.randint(2, 10))  # Simulate variable execution time

            dummy_output = {
                "status": "success",
                "processed_records": 100,
                "metadata": "Worker executed successfully."
            }
            
            s3_uri = storage.upload_task_output(task_workflow_id, task_name, dummy_output)

            # 3. Mark as COMPLETED
            with get_sync_db() as db:
                task = db.get(Task, task_id)
                if task:
                    task.status = "COMPLETED"
                    task.execution_count += 1
                    task.output_uri = s3_uri
                    logger.info(f"[Worker] Task '{task.task_name}' (ID: {task_id}) marked as COMPLETED. Artifact uploaded to {s3_uri}.")

        # 4. The TaskLease context manager exits here. The background thread dies and the lease key is deleted.
        
        # 5. Ping the scheduler to trigger downstream tasks
        try:
            response = requests.post(f"{API_URL}/workflows/{task_workflow_id}/schedule")
            response.raise_for_status()
            logger.info(f"[Worker] Triggered schedule for Workflow {task_workflow_id}. Queued: {response.json().get('queued_tasks')}")
        except requests.RequestException as e:
            logger.error(f"[Worker] Failed to trigger schedule for Workflow {task_workflow_id}: {e}")

if __name__ == "__main__":
    try:
        process_queue()
    except KeyboardInterrupt:
        logger.info("\nWorker shutting down.")