# Distributed Workflow Engine

A fault-tolerant, event-driven DAG (Directed Acyclic Graph) orchestrator built with FastAPI, PostgreSQL, and Redis. This system manages the execution of complex, interdependent task graphs across horizontally scaled worker nodes.

## Architecture

```mermaid
graph TD
    Client([Client / API Request]) --> API[FastAPI Orchestrator]
    
    subgraph Control Plane
        API -->|1. Store DAG State| PG[(PostgreSQL)]
        API -->|2. Push Ready Task IDs| Redis[(Redis Queue)]
    end

    subgraph Data Plane / Workers
        W1[Worker Node 1]
        W2[Worker Node 2]
        W3[Worker Node N]
    end

    Redis -->|3. BRPOP Task| W1
    Redis -.-> W2
    Redis -.-> W3
    
    W1 -->|4. TTL Lease Heartbeat| Redis
    W1 <-->|5. Download/Upload Artifacts| MinIO[(MinIO Object Store)]
    W1 -->|6. Update State to COMPLETED| PG

    subgraph Resilience
        Reaper[Reaper Daemon]
    end

    Reaper -->|"Scan RUNNING Tasks & QUEUED Orphans (> 5 min)"| PG
    Reaper -->|Check Expired Leases| Redis
    Reaper -->|Reset Task State| PG
    Reaper -->|"POST /workflows/{workflow_id}/schedule"| API
```

## Core Engineering Features

* **Durable State Machine:** Postgres-backed orchestration utilizing async SQLAlchemy to handle complex DAG execution, topological dependency resolution, and cascading failures.
* **Distributed Worker Leases:** Thread-safe execution model using Redis TTL-based task leases. Workers claim tasks, establish locks, and maintain background heartbeats during heavy I/O compute.
* **Autonomous Zombie Recovery:** An independent Reaper daemon continuously audits cluster health, safely recovering and re-queuing orphaned tasks from ungracefully terminated worker nodes.
* **Payload Decoupling:** Integration with MinIO (S3-compatible) for distributed object storage, preventing database bloat by strictly separating execution metadata from heavy artifact handoffs.
* **Network Resilience:** Hardened worker polling loops with OS-level keepalives and finite timeouts to gracefully handle silent TCP drops and Docker network isolation.
* **Granular Retry Policies:** Per-task retry budgets (`max_retries`) for transient failure recovery before initiating permanent downstream cascades.
* **Async Serialization:** Enforced `selectinload` eager loading across the async ORM boundary, eliminating `MissingGreenlet` exceptions during API route generation.

## Tech Stack
* **API / Control Plane:** FastAPI, Python, Pydantic
* **State & ORM:** PostgreSQL, SQLAlchemy (Async), Alembic
* **Message Broker & Locks:** Redis
* **Object Storage:** MinIO (AWS S3 SDK / Boto3)
* **Infrastructure:** Docker, Docker Compose

## Local Setup

1. Clone the repository and configure environment variables:
```bash
cp .env.example .env
```

2. Boot the cluster (Database, Broker, Storage, API, Reaper, and 3 Worker Replicas):
```bash
docker-compose up --build --scale worker=3
```

3. Access the services:
* API Docs: `http://localhost:8000/docs`
* MinIO Console: `http://localhost:9001`

## API Usage Example

### Submit a Workflow (`POST /workflows`)

Submit a DAG workflow to the API. The request body takes a `tasks` list where each task defines `task_name` (string), `depends_on` (list of task names), and optional `max_retries` (integer >= 0, defaults to `3`):

```bash
curl -X POST http://localhost:8000/workflows \
-H "Content-Type: application/json" \
-d '{
  "tasks": [
    {
      "task_name": "task_A",
      "depends_on": [],
      "max_retries": 3
    },
    {
      "task_name": "task_B",
      "depends_on": ["task_A"],
      "max_retries": 2
    }
  ]
}'
```

### Retrieve a Workflow (`GET /workflows/{workflow_id}`)

Returns a workflow with its rolled-up `status` (`PENDING`, `RUNNING`, `COMPLETED`, or `FAILED`) and child `tasks` (eager-loaded via `selectinload`), or `404 Not Found` if it does not exist:

```bash
curl http://localhost:8000/workflows/1
```

### List Workflows (`GET /workflows`)

Lists workflows along with their rolled-up statuses and associated tasks:

```bash
curl http://localhost:8000/workflows
```

## Project Structure

```text
app/
├── api/            # FastAPI app, schemas, and DAG scheduler
├── db/             # SQLAlchemy base, models, and sync/async sessions
├── workers/        # Worker queue consumer and Reaper daemon
└── storage.py      # MinIO / S3 object storage client
scripts/            # Standalone operational scripts
alembic/            # Database migrations
tests/              # Unit and integration test suite
```

## Running Tests

The `pytest` suite under `tests/` covers:
* **Unit tests:** `WorkflowCreate` validation (duplicate names, missing dependencies, cycle detection) and `Workflow.status` rollup logic.
* **Integration tests:** end-to-end create → schedule → execute → complete flow, failure cascading to `SKIPPED`, and Reaper recovery for expired `RUNNING` zombies and stuck `QUEUED` orphans.

Install `pytest` and run the test suite:

```bash
pip install pytest
pytest
```

The standalone `scripts/inspect_workflows.py` script is also available for manually inspecting workflows and their tasks directly in the database:

```bash
python -m scripts.inspect_workflows
```