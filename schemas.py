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
        # 1. Map all declared task names in this payload
        available_tasks = {task.task_name for task in self.tasks}
        
        # 2. Iterate through and check for orphans
        for task in self.tasks:
            for dep in task.depends_on:
                if dep not in available_tasks:
                    raise ValueError(
                        f"Task '{task.task_name}' depends on '{dep}', "
                        f"but '{dep}' is not defined in this workflow."
                    )
        return self

class WorkflowResponse(BaseModel):
    id: int
    status: str
    created_at: datetime
    tasks: List[TaskResponse] # Automatically serializes the nested child objects

    model_config = ConfigDict(from_attributes=True)