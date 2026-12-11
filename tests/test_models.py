import pytest

from pipelineops.models import Task, Workflow


def _noop(context):
    return None


def test_task_rejects_empty_id():
    with pytest.raises(ValueError):
        Task(task_id="", func=_noop)


def test_task_rejects_negative_retries():
    with pytest.raises(ValueError):
        Task(task_id="t", func=_noop, retries=-1)


def test_task_rejects_negative_retry_delay():
    with pytest.raises(ValueError):
        Task(task_id="t", func=_noop, retry_delay_seconds=-1)


def test_task_rejects_non_positive_timeout():
    with pytest.raises(ValueError):
        Task(task_id="t", func=_noop, timeout_seconds=0)


def test_workflow_add_task_rejects_duplicates():
    wf = Workflow(workflow_id="w")
    wf.add_task(Task(task_id="a", func=_noop))
    with pytest.raises(ValueError):
        wf.add_task(Task(task_id="a", func=_noop))


def test_workflow_len():
    wf = Workflow(workflow_id="w")
    wf.add_task(Task(task_id="a", func=_noop))
    wf.add_task(Task(task_id="b", func=_noop))
    assert len(wf) == 2
