from collections import deque
from datetime import datetime
from typing import List, Dict, Any, Optional
from pydantic import BaseModel, ConfigDict, Field, model_validator

# --- TASK SCHEMAS ---

class TaskCreate(BaseModel):
    task_name: str
    depends_on: List[str] = Field(default_factory=list)
    max_retries: int = Field(default=3, ge=0, description="Maximum number of retries for this task.")
    

class TaskResponse(BaseModel):
    id: int
    task_name: str
    workflow_id: int
    status: str
    depends_on: List[str]
    output_uri: Optional[str] = None
    updated_at: datetime
    execution_count: int
    max_retries: int
    retry_count: int

    # Tells Pydantic to read data from SQLAlchemy ORM object attributes 
    # (e.g., task.id) instead of expecting a dictionary.
    model_config = ConfigDict(from_attributes=True)

# --- WORKFLOW SCHEMAS ---

class WorkflowCreate(BaseModel):
    tasks: List[TaskCreate] = Field(default_factory=list)

    @model_validator(mode='after')
    def validate_dependencies(self) -> 'WorkflowCreate':
        # 1. Map all declared task names in this payload and reject duplicates
        available_tasks = set()
        for task in self.tasks:
            if task.task_name in available_tasks:
                raise ValueError(
                    f"Duplicate task name '{task.task_name}' found in this workflow."
                )
            available_tasks.add(task.task_name)

        # 2. Iterate through and check for orphans
        for task in self.tasks:
            for dep in task.depends_on:
                if dep not in available_tasks:
                    raise ValueError(
                        f"Task '{task.task_name}' depends on '{dep}', "
                        f"but '{dep}' is not defined in this workflow."
                    )

        # 3. Check for circular dependencies using Kahn's algorithm
        in_degree: Dict[str, int] = {task.task_name: 0 for task in self.tasks}
        dependents: Dict[str, List[str]] = {task.task_name: [] for task in self.tasks}
        for task in self.tasks:
            for dep in set(task.depends_on):
                dependents[dep].append(task.task_name)
                in_degree[task.task_name] += 1

        queue = deque(name for name, degree in in_degree.items() if degree == 0)
        visited = 0
        while queue:
            current = queue.popleft()
            visited += 1
            for dependent in dependents[current]:
                in_degree[dependent] -= 1
                if in_degree[dependent] == 0:
                    queue.append(dependent)

        if visited != len(self.tasks):
            raise ValueError("Circular dependency detected in workflow tasks.")

        return self

class WorkflowResponse(BaseModel):
    id: int
    status: str
    created_at: datetime
    tasks: List[TaskResponse] # Automatically serializes the nested child objects

    model_config = ConfigDict(from_attributes=True)