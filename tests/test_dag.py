import pytest

from pipelineops.dag import (
    DAGValidationError,
    detect_cycle,
    execution_levels,
    topological_order,
    validate_dag,
)
from pipelineops.models import Task, Workflow


def _noop(context):
    return None


def make_workflow(edges: dict[str, list[str]]) -> Workflow:
    """edges: {task_id: [depends_on, ...]}"""
    wf = Workflow(workflow_id="w")
    for task_id, deps in edges.items():
        wf.add_task(Task(task_id=task_id, func=_noop, depends_on=deps))
    return wf


def test_topological_order_respects_dependencies():
    wf = make_workflow({"a": [], "b": ["a"], "c": ["a"], "d": ["b", "c"]})
    order = topological_order(wf)
    assert order.index("a") < order.index("b")
    assert order.index("a") < order.index("c")
    assert order.index("b") < order.index("d")
    assert order.index("c") < order.index("d")
    assert set(order) == {"a", "b", "c", "d"}


def test_topological_order_is_deterministic():
    wf = make_workflow({"z": [], "y": [], "x": ["y", "z"]})
    assert topological_order(wf) == ["y", "z", "x"]


def test_detect_cycle_finds_simple_cycle():
    wf = make_workflow({"a": ["b"], "b": ["c"], "c": ["a"]})
    cycle = detect_cycle(wf)
    assert cycle is not None
    # The cycle should visit a, b and c and return to its start.
    assert set(cycle[:-1]) == {"a", "b", "c"}
    assert cycle[0] == cycle[-1]


def test_detect_cycle_self_loop():
    wf = make_workflow({"a": ["a"]})
    cycle = detect_cycle(wf)
    assert cycle == ["a", "a"]


def test_detect_cycle_returns_none_for_valid_dag():
    wf = make_workflow({"a": [], "b": ["a"]})
    assert detect_cycle(wf) is None


def test_topological_order_raises_on_cycle():
    wf = make_workflow({"a": ["b"], "b": ["a"]})
    with pytest.raises(DAGValidationError):
        topological_order(wf)


def test_unknown_dependency_raises():
    wf = make_workflow({"a": ["ghost"]})
    with pytest.raises(DAGValidationError):
        topological_order(wf)


def test_validate_dag_rejects_empty_workflow():
    wf = Workflow(workflow_id="empty")
    with pytest.raises(DAGValidationError):
        validate_dag(wf)


def test_validate_dag_accepts_valid_workflow():
    wf = make_workflow({"a": [], "b": ["a"]})
    validate_dag(wf)  # should not raise


def test_execution_levels_groups_independent_tasks():
    wf = make_workflow({"a": [], "b": [], "c": ["a", "b"], "d": ["c"]})
    levels = execution_levels(wf)
    assert levels[0] == ["a", "b"]
    assert levels[1] == ["c"]
    assert levels[2] == ["d"]


def test_execution_levels_raises_on_cycle():
    wf = make_workflow({"a": ["b"], "b": ["a"]})
    with pytest.raises(DAGValidationError):
        execution_levels(wf)
