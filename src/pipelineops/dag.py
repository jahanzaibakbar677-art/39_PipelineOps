"""DAG validation and ordering for workflow execution.

Implements cycle detection and Kahn's algorithm for topological sorting,
plus a "level" decomposition that groups tasks that could, in principle,
run independently/in parallel because none of them depends on another
task in the same group.
"""

from __future__ import annotations

from pipelineops.models import Workflow


class DAGValidationError(ValueError):
    """Raised when a workflow's task graph is not a valid DAG."""


def _build_adjacency(workflow: Workflow) -> tuple[dict[str, list[str]], dict[str, int]]:
    """Return (successors, in_degree) for the workflow's dependency graph.

    ``successors[a]`` lists tasks that depend directly on ``a``.
    ``in_degree[t]`` is the number of direct dependencies of ``t``.
    """
    task_ids = set(workflow.tasks.keys())
    successors: dict[str, list[str]] = {tid: [] for tid in task_ids}
    in_degree: dict[str, int] = {tid: 0 for tid in task_ids}

    for task in workflow.tasks.values():
        for dep in task.depends_on:
            if dep not in task_ids:
                raise DAGValidationError(
                    f"Task '{task.task_id}' depends on unknown task '{dep}'"
                )
            successors[dep].append(task.task_id)
            in_degree[task.task_id] += 1

    return successors, in_degree


def detect_cycle(workflow: Workflow) -> list[str] | None:
    """Return a cycle (list of task ids) if one exists, else ``None``.

    Uses iterative depth-first search with a recursion-stack set so it
    works for arbitrarily large graphs without hitting Python's call
    stack limit.
    """
    WHITE, GRAY, BLACK = 0, 1, 2
    color: dict[str, int] = {tid: WHITE for tid in workflow.tasks}
    parent: dict[str, str | None] = {tid: None for tid in workflow.tasks}

    for start in workflow.tasks:
        if color[start] != WHITE:
            continue
        stack = [(start, iter(workflow.tasks[start].depends_on))]
        color[start] = GRAY
        while stack:
            node, it = stack[-1]
            advanced = False
            for dep in it:
                if dep not in workflow.tasks:
                    continue  # reported separately by _build_adjacency
                if color[dep] == WHITE:
                    color[dep] = GRAY
                    parent[dep] = node
                    stack.append((dep, iter(workflow.tasks[dep].depends_on)))
                    advanced = True
                    break
                if color[dep] == GRAY:
                    # Found a back-edge: reconstruct the cycle node -> ... -> dep -> node
                    cycle = [node]
                    cur = node
                    while cur != dep:
                        cur = parent[cur]
                        cycle.append(cur)
                    cycle.append(node)
                    cycle.reverse()
                    return cycle
            if not advanced:
                color[node] = BLACK
                stack.pop()
    return None


def topological_order(workflow: Workflow) -> list[str]:
    """Return a flat, dependency-respecting execution order (Kahn's algorithm).

    Raises :class:`DAGValidationError` if the graph contains a cycle or
    references an unknown task.
    """
    successors, in_degree = _build_adjacency(workflow)

    cycle = detect_cycle(workflow)
    if cycle is not None:
        raise DAGValidationError(
            "Circular dependency detected: " + " -> ".join(cycle)
        )

    # Deterministic ordering: process ready tasks in insertion order.
    ready = [tid for tid in workflow.tasks if in_degree[tid] == 0]
    ready.sort()
    order: list[str] = []
    remaining = dict(in_degree)

    while ready:
        ready.sort()
        node = ready.pop(0)
        order.append(node)
        for succ in successors[node]:
            remaining[succ] -= 1
            if remaining[succ] == 0:
                ready.append(succ)

    if len(order) != len(workflow.tasks):
        # Should be unreachable since detect_cycle already ran, but kept
        # as a defensive check.
        raise DAGValidationError("Circular dependency detected in workflow graph")

    return order


def execution_levels(workflow: Workflow) -> list[list[str]]:
    """Group tasks into levels; tasks in the same level have no
    dependency relationship between them and could execute independently
    (e.g. in parallel), provided every earlier level has completed.
    """
    successors, in_degree = _build_adjacency(workflow)

    cycle = detect_cycle(workflow)
    if cycle is not None:
        raise DAGValidationError(
            "Circular dependency detected: " + " -> ".join(cycle)
        )

    remaining = dict(in_degree)
    levels: list[list[str]] = []
    current = sorted(tid for tid, deg in remaining.items() if deg == 0)

    while current:
        levels.append(current)
        nxt: set[str] = set()
        for node in current:
            for succ in successors[node]:
                remaining[succ] -= 1
                if remaining[succ] == 0:
                    nxt.add(succ)
        current = sorted(nxt)

    total = sum(len(level) for level in levels)
    if total != len(workflow.tasks):
        raise DAGValidationError("Circular dependency detected in workflow graph")

    return levels


def validate_dag(workflow: Workflow) -> None:
    """Raise :class:`DAGValidationError` if the workflow is not a valid DAG."""
    if not workflow.tasks:
        raise DAGValidationError(f"Workflow '{workflow.workflow_id}' has no tasks")
    topological_order(workflow)  # raises on cycles/unknown deps
