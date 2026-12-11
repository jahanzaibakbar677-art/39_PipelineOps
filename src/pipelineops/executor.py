"""DAG-aware workflow execution engine.

Responsibilities:
  - walk the workflow's tasks in a dependency-respecting order
  - track per-task state (pending/running/success/failed/skipped)
  - retry a failing task up to its configured ``retries``, waiting
    ``retry_delay_seconds`` between attempts
  - enforce an optional per-task timeout without killing the whole process
  - skip downstream tasks whose dependencies did not succeed, without
    raising and without corrupting already-recorded execution history
  - persist every state transition to the SQLite-backed :class:`Store`
"""

from __future__ import annotations

import time
import traceback
from concurrent.futures import ThreadPoolExecutor
from concurrent.futures import TimeoutError as FutureTimeoutError
from dataclasses import dataclass, field
from typing import Any

from pipelineops.dag import topological_order, validate_dag
from pipelineops.logging_utils import get_logger
from pipelineops.models import Task, TaskRunResult, TaskState, Workflow, WorkflowRunState
from pipelineops.persistence import Store, utcnow_iso

logger = get_logger(__name__)


@dataclass
class WorkflowRunReport:
    """Summary of one workflow execution, returned to callers (and the CLI)."""

    run_id: int
    workflow_id: str
    state: WorkflowRunState
    duration_seconds: float
    task_results: dict[str, TaskRunResult] = field(default_factory=dict)

    @property
    def succeeded(self) -> bool:
        return self.state == WorkflowRunState.SUCCESS

    @property
    def failed_tasks(self) -> list[str]:
        return [
            tid
            for tid, r in self.task_results.items()
            if r.state == TaskState.FAILED
        ]

    @property
    def skipped_tasks(self) -> list[str]:
        return [
            tid
            for tid, r in self.task_results.items()
            if r.state == TaskState.SKIPPED
        ]


class WorkflowExecutor:
    """Executes a single :class:`Workflow` against a :class:`Store`."""

    def __init__(self, store: Store):
        self.store = store

    def _run_task_once(self, task: Task, context: dict[str, Any]) -> Any:
        """Run ``task.func`` once, honoring ``task.timeout_seconds``.

        Raises whatever exception the task raised, or
        :class:`TimeoutError` if the timeout elapsed.
        """
        if task.timeout_seconds is None:
            return task.func(context)

        with ThreadPoolExecutor(max_workers=1) as pool:
            future = pool.submit(task.func, context)
            try:
                return future.result(timeout=task.timeout_seconds)
            except FutureTimeoutError as exc:
                raise TimeoutError(
                    f"Task '{task.task_id}' exceeded timeout of "
                    f"{task.timeout_seconds}s"
                ) from exc

    def _execute_task_with_retries(
        self, task: Task, context: dict[str, Any], run_id: int
    ) -> TaskRunResult:
        task_run_id = self.store.create_task_run(run_id, task.task_id)
        started_at = utcnow_iso()
        overall_start = time.monotonic()

        attempts = 0
        last_error: str | None = None
        result: Any = None
        state = TaskState.FAILED

        max_attempts = task.retries + 1
        while attempts < max_attempts:
            attempts += 1
            attempt_label = f"attempt {attempts}/{max_attempts}"
            logger.info("Task '%s' starting (%s)", task.task_id, attempt_label)
            try:
                result = self._run_task_once(task, context)
                state = TaskState.SUCCESS
                last_error = None
                logger.info("Task '%s' succeeded (%s)", task.task_id, attempt_label)
                break
            except Exception as exc:  # noqa: BLE001 - task failures are data, not bugs
                last_error = f"{type(exc).__name__}: {exc}"
                logger.warning(
                    "Task '%s' failed on %s: %s", task.task_id, attempt_label, last_error
                )
                logger.debug("Traceback for '%s':\n%s", task.task_id, traceback.format_exc())
                state = TaskState.FAILED
                if attempts < max_attempts and task.retry_delay_seconds > 0:
                    time.sleep(task.retry_delay_seconds)

        duration = time.monotonic() - overall_start
        self.store.finish_task_run(
            task_run_id,
            state=state.value,
            attempts=attempts,
            duration_seconds=duration,
            error=last_error,
            result=result,
        )
        return TaskRunResult(
            task_id=task.task_id,
            state=state,
            attempts=attempts,
            duration_seconds=duration,
            result=result,
            error=last_error,
            started_at=started_at,
            ended_at=utcnow_iso(),
        )

    def run(
        self,
        workflow: Workflow,
        params: dict[str, Any] | None = None,
        trigger_type: str = "manual",
    ) -> WorkflowRunReport:
        """Validate, then execute, ``workflow`` end to end.

        A task is skipped (never invoked) if any of its direct
        dependencies did not reach :data:`TaskState.SUCCESS`. A skipped
        or failed task never raises out of this method; the failure is
        recorded and execution continues so later, independent branches
        of the DAG still run and the history stays intact.
        """
        validate_dag(workflow)
        order = topological_order(workflow)
        run_params = params or {}

        self.store.register_workflow(
            workflow.workflow_id, workflow.description, len(workflow.tasks)
        )
        run_id = self.store.create_workflow_run(workflow.workflow_id, trigger_type, run_params)
        logger.info(
            "Workflow '%s' run #%d starting with %d task(s)",
            workflow.workflow_id,
            run_id,
            len(order),
        )

        run_start = time.monotonic()
        results: dict[str, TaskRunResult] = {}

        for task_id in order:
            task = workflow.tasks[task_id]
            upstream_failed = [
                dep
                for dep in task.depends_on
                if results.get(dep) is None
                or results[dep].state != TaskState.SUCCESS
            ]
            if upstream_failed:
                reason = (
                    "Skipped: upstream dependency did not succeed: "
                    + ", ".join(upstream_failed)
                )
                logger.info("Task '%s' skipped — %s", task_id, reason)
                self.store.record_skipped_task(run_id, task_id, reason)
                results[task_id] = TaskRunResult(
                    task_id=task_id,
                    state=TaskState.SKIPPED,
                    attempts=0,
                    duration_seconds=0.0,
                    error=reason,
                )
                continue

            upstream_results = {
                dep: results[dep].result for dep in task.depends_on if dep in results
            }
            context = {
                "params": {**task.params, **run_params.get(task_id, {})},
                "upstream_results": upstream_results,
                "run_id": run_id,
                "workflow_id": workflow.workflow_id,
            }
            results[task_id] = self._execute_task_with_retries(task, context, run_id)

        duration = time.monotonic() - run_start
        has_failure = any(r.state == TaskState.FAILED for r in results.values())
        has_success = any(r.state == TaskState.SUCCESS for r in results.values())
        # Note: a SKIPPED task always traces back to a failed (or
        # transitively skipped) dependency, so has_failure is already
        # True whenever any task was skipped.
        if has_failure and has_success:
            final_state = WorkflowRunState.PARTIAL_FAILURE
        elif has_failure:
            final_state = WorkflowRunState.FAILED
        else:
            final_state = WorkflowRunState.SUCCESS

        self.store.finish_workflow_run(run_id, final_state.value, duration)
        logger.info(
            "Workflow '%s' run #%d finished: %s (%.3fs)",
            workflow.workflow_id,
            run_id,
            final_state.value,
            duration,
        )

        return WorkflowRunReport(
            run_id=run_id,
            workflow_id=workflow.workflow_id,
            state=final_state,
            duration_seconds=duration,
            task_results=results,
        )
