import pytest

from app.api.task_scheduler import compute_workflow_status


@pytest.mark.parametrize(
    ("statuses", "expected"),
    [
        ([], "PENDING"),
        (["PENDING"], "PENDING"),
        (["PENDING", "PENDING"], "PENDING"),
        (["QUEUED"], "RUNNING"),
        (["QUEUED", "PENDING"], "RUNNING"),
        (["QUEUED", "COMPLETED"], "RUNNING"),
        (["QUEUED", "FAILED"], "RUNNING"),
        (["QUEUED", "PENDING", "COMPLETED", "FAILED"], "RUNNING"),
        (["RUNNING"], "RUNNING"),
        (["RUNNING", "PENDING"], "RUNNING"),
        (["RUNNING", "COMPLETED"], "RUNNING"),
        (["RUNNING", "FAILED"], "RUNNING"),
        (["RUNNING", "PENDING", "COMPLETED", "FAILED"], "RUNNING"),
        (["COMPLETED"], "COMPLETED"),
        (["COMPLETED", "COMPLETED"], "COMPLETED"),
        (["FAILED"], "FAILED"),
        (["COMPLETED", "FAILED"], "FAILED"),
        (["SKIPPED"], "FAILED"),
        (["COMPLETED", "SKIPPED"], "FAILED"),
        (["COMPLETED", "FAILED", "SKIPPED"], "FAILED"),
        (["COMPLETED", "PENDING"], "PENDING"),
        (["FAILED", "PENDING"], "PENDING"),
        (["SKIPPED", "PENDING"], "PENDING"),
    ],
)
def test_compute_workflow_status(statuses, expected):
    assert compute_workflow_status(statuses) == expected


def test_compute_workflow_status_accepts_generator():
    gen = (s for s in ["COMPLETED", "COMPLETED"])
    assert compute_workflow_status(gen) == "COMPLETED"
