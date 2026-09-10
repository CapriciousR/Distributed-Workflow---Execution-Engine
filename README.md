# Distributed Workflow Engine

A fault-tolerant, event-driven DAG (Directed Acyclic Graph) orchestrator built with FastAPI, PostgreSQL, and Redis. This system manages the execution of complex, interdependent task graphs across horizontally scaled worker nodes.

## Architecture

```mermaid
graph TD
    Client([Client / API Request]) --> API[FastAPI Orchestrator]
    
    subgraph Control Plane
        API -->|1. Store DAG State| PG[(PostgreSQL)]
        API -->|2. Upload Input| MinIO[(MinIO Object Store)]
        API -->|3. Push Ready Task IDs| Redis[(Redis Queue)]
    end

    subgraph Data Plane / Workers
        W1[Worker Node 1]
        W2[Worker Node 2]
        W3[Worker Node N]
    end

    Redis -->|4. BLPOP Task| W1
    Redis -.-> W2
    Redis -.-> W3
    
    W1 -->|5. TTL Lease Heartbeat| Redis
    W1 <-->|6. Download/Upload Artifacts| MinIO
    W1 -->|7. Update State to COMPLETED| PG

    subgraph Resilience
        Reaper[Reaper Daemon]
    end

    Reaper -->|Scan RUNNING Tasks| PG
    Reaper -->|Check Expired Leases| Redis
    Reaper -->|Re-queue Orphaned Tasks| Redis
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

Submit a DAG workflow to the API:

```bash
curl -X POST http://localhost:8000/workflows \
-H "Content-Type: application/json" \
-d '{
  "name": "data-pipeline",
  "tasks": [
    {
      "id": "task_A",
      "action": "extract_data",
      "parameters": {"source": "api"},
      "depends_on": []
    },
    {
      "id": "task_B",
      "action": "transform_data",
      "parameters": {"format": "json"},
      "depends_on": ["task_A"]
    }
  ]
}'
```