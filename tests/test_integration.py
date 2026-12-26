from datetime import UTC, datetime, timedelta
from urllib.parse import urlparse

from sqlalchemy import update

from app.db.models import Task, Workflow
from app.workers import reaper


def _run_worker_once(worker_module, fake_redis) -> None:
    """Execute a single task from fake_redis via worker.process_queue() and exit cleanly."""
    original_brpop = fake_redis.brpop
    calls = {"count": 0}

    def _single_shot_brpop(keys, timeout=0):
        if calls["count"] == 0:
            calls["count"] += 1
            return original_brpop(keys, timeout=timeout)
        raise KeyboardInterrupt("stop after single task")

    fake_redis.brpop = _single_shot_brpop
    try:
        worker_module.process_queue()
    except KeyboardInterrupt:
        pass
    finally:
        fake_redis.brpop = original_brpop


def _route_worker_post_to_client(worker_module, client, monkeypatch) -> None:
    def _post(url, *args, **kwargs):
        parsed = urlparse(url)
        return client.post(parsed.path)

    monkeypatch.setattr(worker_module.requests, "post", _post)


def test_happy_path_linear_workflow(client, worker_module, fake_redis, monkeypatch):
    _route_worker_post_to_client(worker_module, client, monkeypatch)

    create_resp = client.post(
        "/workflows",
        json={
            "tasks": [
                {"task_name": "A", "depends_on": []},
                {"task_name": "B", "depends_on": ["A"]},
                {"task_name": "C", "depends_on": ["B"]},
            ]
        },
    )
    assert create_resp.status_code == 201
    wf = create_resp.json()
    wf_id = wf["id"]
    assert wf["status"] == "RUNNING"

    tasks_by_name = {t["task_name"]: t for t in wf["tasks"]}
    assert tasks_by_name["A"]["status"] == "QUEUED"
    assert tasks_by_name["B"]["status"] == "PENDING"
    assert tasks_by_name["C"]["status"] == "PENDING"

    # GET /workflows/{id}, GET /workflows, and 404 on missing ID
    get_resp = client.get(f"/workflows/{wf_id}")
    assert get_resp.status_code == 200
    assert get_resp.json()["id"] == wf_id
    assert get_resp.json()["status"] == "RUNNING"

    list_resp = client.get("/workflows")
    assert list_resp.status_code == 200
    assert any(item["id"] == wf_id for item in list_resp.json())

    missing_resp = client.get("/workflows/999999")
    assert missing_resp.status_code == 404

    # Execute A -> unlocks and queues B
    _run_worker_once(worker_module, fake_redis)
    after_a = client.get(f"/workflows/{wf_id}").json()
    assert after_a["status"] == "RUNNING"
    by_name = {t["task_name"]: t for t in after_a["tasks"]}
    assert by_name["A"]["status"] == "COMPLETED"
    assert by_name["A"]["execution_count"] == 1
    assert by_name["A"]["output_uri"].startswith("s3://")
    assert by_name["B"]["status"] == "QUEUED"
    assert by_name["C"]["status"] == "PENDING"
    assert fake_redis.exists(f"lease:task:{by_name['A']['id']}") == 0

    # Execute B -> unlocks and queues C
    _run_worker_once(worker_module, fake_redis)
    after_b = client.get(f"/workflows/{wf_id}").json()
    assert after_b["status"] == "RUNNING"
    by_name = {t["task_name"]: t for t in after_b["tasks"]}
    assert by_name["B"]["status"] == "COMPLETED"
    assert by_name["B"]["execution_count"] == 1
    assert by_name["B"]["output_uri"].startswith("s3://")
    assert by_name["C"]["status"] == "QUEUED"

    # Execute C -> workflow COMPLETED
    _run_worker_once(worker_module, fake_redis)
    after_c = client.get(f"/workflows/{wf_id}").json()
    assert after_c["status"] == "COMPLETED"
    by_name = {t["task_name"]: t for t in after_c["tasks"]}
    for name in ("A", "B", "C"):
        assert by_name[name]["status"] == "COMPLETED"
        assert by_name[name]["execution_count"] == 1
        assert by_name[name]["output_uri"].startswith("s3://")
        assert fake_redis.exists(f"lease:task:{by_name[name]['id']}") == 0

    assert not fake_redis.queues.get("task_queue")


def test_upstream_failure_cascades_to_skipped_and_fails_workflow(client, sync_db):
    create_resp = client.post(
        "/workflows",
        json={
            "tasks": [
                {"task_name": "A", "depends_on": []},
                {"task_name": "B", "depends_on": ["A"]},
                {"task_name": "C", "depends_on": ["B"]},
            ]
        },
    )
    assert create_resp.status_code == 201
    wf = create_resp.json()
    wf_id = wf["id"]
    task_a_id = next(t["id"] for t in wf["tasks"] if t["task_name"] == "A")

    with sync_db() as db:
        task_a = db.get(Task, task_a_id)
        task_a.status = "FAILED"

    sched_resp = client.post(f"/workflows/{wf_id}/schedule")
    assert sched_resp.status_code == 202
    sched_body = sched_resp.json()
    assert set(sched_body["skipped_tasks"]) == {"B", "C"}
    assert sched_body["queued_tasks"] == []
    assert sched_body["workflow_status"] == "FAILED"

    wf_resp = client.get(f"/workflows/{wf_id}")
    assert wf_resp.status_code == 200
    wf_data = wf_resp.json()
    assert wf_data["status"] == "FAILED"
    statuses = {t["task_name"]: t["status"] for t in wf_data["tasks"]}
    assert statuses == {"A": "FAILED", "B": "SKIPPED", "C": "SKIPPED"}


def test_reaper_zombie_recovery(client, sync_db, fake_redis):
    with sync_db() as db:
        wf = Workflow(status="RUNNING")
        retryable = Task(
            task_name="retryable",
            depends_on=[],
            status="RUNNING",
            retry_count=0,
            max_retries=3,
        )
        exhausted = Task(
            task_name="exhausted",
            depends_on=[],
            status="RUNNING",
            retry_count=2,
            max_retries=2,
        )
        downstream = Task(
            task_name="downstream",
            depends_on=["exhausted"],
            status="PENDING",
            retry_count=0,
            max_retries=3,
        )
        healthy = Task(
            task_name="healthy",
            depends_on=[],
            status="RUNNING",
            retry_count=0,
            max_retries=3,
        )
        wf.tasks.extend([retryable, exhausted, downstream, healthy])
        db.add(wf)
        db.flush()

        wf_id = wf.id
        retryable_id = retryable.id
        exhausted_id = exhausted.id
        downstream_id = downstream.id
        healthy_id = healthy.id

    # Only the healthy task holds an active lease in Redis
    fake_redis.set(f"lease:task:{healthy_id}", "active", ex=60)

    with sync_db() as db:
        affected = reaper.sweep_zombies(db)

    assert affected == {wf_id}

    with sync_db() as db:
        assert db.get(Task, retryable_id).status == "PENDING"
        assert db.get(Task, retryable_id).retry_count == 1
        assert db.get(Task, exhausted_id).status == "FAILED"
        assert db.get(Task, exhausted_id).retry_count == 2
        assert db.get(Task, healthy_id).status == "RUNNING"
        assert db.get(Task, healthy_id).retry_count == 0

    sched_resp = client.post(f"/workflows/{wf_id}/schedule")
    assert sched_resp.status_code == 202
    sched_body = sched_resp.json()
    assert sched_body["queued_tasks"] == ["retryable"]
    assert sched_body["skipped_tasks"] == ["downstream"]
    assert sched_body["workflow_status"] == "RUNNING"

    with sync_db() as db:
        assert db.get(Task, retryable_id).status == "QUEUED"
        assert db.get(Task, downstream_id).status == "SKIPPED"
        assert db.get(Task, healthy_id).status == "RUNNING"


def test_reaper_orphan_recovery(client, sync_db, fake_redis):
    now_utc = datetime.now(UTC)
    with sync_db() as db:
        wf = Workflow(status="RUNNING")
        stale = Task(task_name="stale", depends_on=[], status="QUEUED")
        fresh = Task(task_name="fresh", depends_on=[], status="QUEUED")
        wf.tasks.extend([stale, fresh])
        db.add(wf)
        db.flush()

        wf_id = wf.id
        stale_id = stale.id
        fresh_id = fresh.id

        # Use explicit UPDATE so SQLAlchemy onupdate=func.now() does not overwrite test timestamps
        db.execute(
            update(Task)
            .where(Task.id == stale_id)
            .values(updated_at=now_utc - timedelta(minutes=10))
        )
        db.execute(
            update(Task)
            .where(Task.id == fresh_id)
            .values(updated_at=now_utc - timedelta(minutes=1))
        )

    with sync_db() as db:
        affected = reaper.sweep_orphans(db)

    assert affected == {wf_id}

    with sync_db() as db:
        assert db.get(Task, stale_id).status == "PENDING"
        assert db.get(Task, fresh_id).status == "QUEUED"

    sched_resp = client.post(f"/workflows/{wf_id}/schedule")
    assert sched_resp.status_code == 202
    sched_body = sched_resp.json()
    assert sched_body["queued_tasks"] == ["stale"]
    assert sched_body["skipped_tasks"] == []
    assert sched_body["workflow_status"] == "RUNNING"
    assert list(fake_redis.queues["task_queue"]) == [str(stale_id)]
