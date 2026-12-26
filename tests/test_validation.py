import pytest
from pydantic import ValidationError

from app.api.schemas import TaskCreate, WorkflowCreate


def test_valid_linear_dag():
    workflow = WorkflowCreate(
        tasks=[
            TaskCreate(task_name="A", depends_on=[]),
            TaskCreate(task_name="B", depends_on=["A"]),
            TaskCreate(task_name="C", depends_on=["B"]),
        ]
    )
    assert [t.task_name for t in workflow.tasks] == ["A", "B", "C"]


def test_valid_diamond_dag():
    workflow = WorkflowCreate(
        tasks=[
            TaskCreate(task_name="A", depends_on=[]),
            TaskCreate(task_name="B", depends_on=["A"]),
            TaskCreate(task_name="C", depends_on=["A"]),
            TaskCreate(task_name="D", depends_on=["B", "C"]),
        ]
    )
    assert len(workflow.tasks) == 4


def test_empty_task_list_is_valid():
    workflow = WorkflowCreate(tasks=[])
    assert workflow.tasks == []


def test_missing_dependency_raises_validation_error():
    with pytest.raises(ValidationError, match="not defined"):
        WorkflowCreate(
            tasks=[
                TaskCreate(task_name="A", depends_on=["missing"]),
            ]
        )


def test_duplicate_task_name_raises_validation_error():
    with pytest.raises(ValidationError, match="Duplicate task name"):
        WorkflowCreate(
            tasks=[
                TaskCreate(task_name="A", depends_on=[]),
                TaskCreate(task_name="A", depends_on=[]),
            ]
        )


def test_self_dependency_cycle_raises_validation_error():
    with pytest.raises(ValidationError, match="Circular dependency"):
        WorkflowCreate(
            tasks=[
                TaskCreate(task_name="A", depends_on=["A"]),
            ]
        )


def test_two_node_cycle_raises_validation_error():
    with pytest.raises(ValidationError, match="Circular dependency"):
        WorkflowCreate(
            tasks=[
                TaskCreate(task_name="A", depends_on=["B"]),
                TaskCreate(task_name="B", depends_on=["A"]),
            ]
        )


def test_three_node_cycle_raises_validation_error():
    with pytest.raises(ValidationError, match="Circular dependency"):
        WorkflowCreate(
            tasks=[
                TaskCreate(task_name="A", depends_on=["C"]),
                TaskCreate(task_name="B", depends_on=["A"]),
                TaskCreate(task_name="C", depends_on=["B"]),
            ]
        )


def test_duplicate_entries_in_depends_on_are_allowed():
    workflow = WorkflowCreate(
        tasks=[
            TaskCreate(task_name="A", depends_on=[]),
            TaskCreate(task_name="B", depends_on=["A", "A"]),
        ]
    )
    assert workflow.tasks[1].depends_on == ["A", "A"]


def test_negative_max_retries_raises_validation_error():
    with pytest.raises(ValidationError):
        TaskCreate(task_name="A", max_retries=-1)


def test_zero_max_retries_succeeds():
    task = TaskCreate(task_name="A", max_retries=0)
    assert task.max_retries == 0
