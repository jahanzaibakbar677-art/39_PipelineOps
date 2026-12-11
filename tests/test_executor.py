import tempfile
import time

from pipelineops.executor import WorkflowExecutor
from pipelineops.models import Task, TaskState, Workflow, WorkflowRunState
from pipelineops.persistence import Store


def test_successful_linear_workflow(tmp_store):
    calls = []

    def a(ctx):
        calls.append("a")
        return 1

    def b(ctx):
        calls.append("b")
        assert ctx["upstream_results"]["a"] == 1
        return 2

    wf = Workflow(workflow_id="lin")
    wf.add_task(Task(task_id="a", func=a))
    wf.add_task(Task(task_id="b", func=b, depends_on=["a"]))

    report = WorkflowExecutor(tmp_store).run(wf)

    assert report.state == WorkflowRunState.SUCCESS
    assert calls == ["a", "b"]
    assert report.task_results["a"].state == TaskState.SUCCESS
    assert report.task_results["b"].state == TaskState.SUCCESS


def test_failed_task_skips_downstream_without_raising(tmp_store):
    def fails(ctx):
        raise RuntimeError("boom")

    downstream_called = []

    def downstream(ctx):
        downstream_called.append(True)
        return None

    wf = Workflow(workflow_id="fail")
    wf.add_task(Task(task_id="a", func=fails))
    wf.add_task(Task(task_id="b", func=downstream, depends_on=["a"]))

    report = WorkflowExecutor(tmp_store).run(wf)

    assert report.state == WorkflowRunState.FAILED
    assert report.task_results["a"].state == TaskState.FAILED
    assert report.task_results["b"].state == TaskState.SKIPPED
    assert downstream_called == []


def test_independent_branch_still_runs_after_sibling_failure(tmp_store):
    def fails(ctx):
        raise RuntimeError("boom")

    def ok(ctx):
        return "fine"

    wf = Workflow(workflow_id="partial")
    wf.add_task(Task(task_id="a", func=fails))
    wf.add_task(Task(task_id="b", func=ok))  # independent of 'a'
    wf.add_task(Task(task_id="c", func=ok, depends_on=["a"]))

    report = WorkflowExecutor(tmp_store).run(wf)

    assert report.state == WorkflowRunState.PARTIAL_FAILURE
    assert report.task_results["b"].state == TaskState.SUCCESS
    assert report.task_results["c"].state == TaskState.SKIPPED


def test_retries_until_success():
    attempts = {"count": 0}

    def flaky(ctx):
        attempts["count"] += 1
        if attempts["count"] < 3:
            raise RuntimeError("not yet")
        return "ok"

    with tempfile.TemporaryDirectory() as d:
        store = Store(f"{d}/t.db")
        wf = Workflow(workflow_id="retry")
        wf.add_task(Task(task_id="a", func=flaky, retries=3, retry_delay_seconds=0))
        report = WorkflowExecutor(store).run(wf)
        store.close()

    assert report.task_results["a"].state == TaskState.SUCCESS
    assert report.task_results["a"].attempts == 3
    assert attempts["count"] == 3


def test_retries_exhausted_marks_failed(tmp_store):
    def always_fails(ctx):
        raise RuntimeError("nope")

    wf = Workflow(workflow_id="retry_fail")
    wf.add_task(Task(task_id="a", func=always_fails, retries=2, retry_delay_seconds=0))

    report = WorkflowExecutor(tmp_store).run(wf)

    assert report.task_results["a"].state == TaskState.FAILED
    assert report.task_results["a"].attempts == 3  # 1 initial + 2 retries


def test_task_timeout_is_enforced(tmp_store):
    def slow(ctx):
        time.sleep(1.0)
        return "too slow"

    wf = Workflow(workflow_id="timeout")
    wf.add_task(Task(task_id="a", func=slow, timeout_seconds=0.1))

    report = WorkflowExecutor(tmp_store).run(wf)

    assert report.task_results["a"].state == TaskState.FAILED
    assert "timeout" in report.task_results["a"].error.lower()


def test_execution_history_persists_across_run(tmp_store):
    def ok(ctx):
        return 42

    wf = Workflow(workflow_id="persist_check")
    wf.add_task(Task(task_id="a", func=ok))

    report = WorkflowExecutor(tmp_store).run(wf)

    run_row = tmp_store.get_workflow_run(report.run_id)
    assert run_row["state"] == "success"

    task_rows = tmp_store.list_task_runs(report.run_id)
    assert len(task_rows) == 1
    assert task_rows[0]["task_id"] == "a"
    assert task_rows[0]["state"] == "success"


def test_params_merge_with_run_overrides(tmp_store):
    seen = {}

    def capture(ctx):
        seen.update(ctx["params"])
        return None

    wf = Workflow(workflow_id="params")
    wf.add_task(Task(task_id="a", func=capture, params={"x": 1, "y": 2}))

    WorkflowExecutor(tmp_store).run(wf, params={"a": {"y": 99, "z": 3}})

    assert seen == {"x": 1, "y": 99, "z": 3}
