"""Core data model: tasks, workflows and execution-state enums."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Callable


class TaskState(str, Enum):
    """Lifecycle states for a single task execution."""

    PENDING = "pending"
    RUNNING = "running"
    SUCCESS = "success"
    FAILED = "failed"
    SKIPPED = "skipped"
    RETRYING = "retrying"


class WorkflowRunState(str, Enum):
    """Lifecycle states for a workflow run (collection of task runs)."""

    PENDING = "pending"
    RUNNING = "running"
    SUCCESS = "success"
    FAILED = "failed"
    PARTIAL_FAILURE = "partial_failure"


@dataclass
class Task:
    """A single unit of work inside a :class:`Workflow`.

    ``func`` receives a single ``context`` dict containing:
      - ``params``: this task's configured parameters merged with any
        run-time overrides
      - ``upstream_results``: a dict of ``{task_id: result}`` for every
        direct dependency that completed successfully

    ``func`` must return a JSON-serializable result (or ``None``) and
    raise an exception to signal failure.
    """

    task_id: str
    func: Callable[[dict[str, Any]], Any]
    depends_on: list[str] = field(default_factory=list)
    params: dict[str, Any] = field(default_factory=dict)
    retries: int = 0
    retry_delay_seconds: float = 0.0
    timeout_seconds: float | None = None
    description: str = ""

    def __post_init__(self) -> None:
        if not self.task_id or not self.task_id.strip():
            raise ValueError("Task.task_id must be a non-empty string")
        if self.retries < 0:
            raise ValueError("Task.retries must be >= 0")
        if self.retry_delay_seconds < 0:
            raise ValueError("Task.retry_delay_seconds must be >= 0")
        if self.timeout_seconds is not None and self.timeout_seconds <= 0:
            raise ValueError("Task.timeout_seconds must be > 0 when set")


@dataclass
class Workflow:
    """A named, versioned collection of tasks forming a DAG."""

    workflow_id: str
    tasks: dict[str, Task] = field(default_factory=dict)
    description: str = ""

    def add_task(self, task: Task) -> "Workflow":
        if task.task_id in self.tasks:
            raise ValueError(
                f"Duplicate task_id '{task.task_id}' in workflow '{self.workflow_id}'"
            )
        self.tasks[task.task_id] = task
        return self

    def __len__(self) -> int:
        return len(self.tasks)


@dataclass
class TaskRunResult:
    """Outcome of executing a single task (possibly across retries)."""

    task_id: str
    state: TaskState
    attempts: int
    duration_seconds: float
    result: Any = None
    error: str | None = None
    started_at: str | None = None
    ended_at: str | None = None
