from pipelineops import monitoring
from pipelineops.executor import WorkflowExecutor
from pipelineops.models import Task, Workflow


def test_workflow_summary_handles_no_runs(tmp_store):
    text = monitoring.workflow_summary(tmp_store)
    assert "No runs recorded" in text


def test_failure_report_handles_no_failures(tmp_store):
    text = monitoring.failure_report(tmp_store)
    assert "No task failures" in text


def test_workflow_summary_and_failure_report_after_run(tmp_store):
    def fails(ctx):
        raise RuntimeError("boom")

    wf = Workflow(workflow_id="demo")
    wf.add_task(Task(task_id="a", func=fails))
    WorkflowExecutor(tmp_store).run(wf)

    summary = monitoring.workflow_summary(tmp_store)
    assert "demo" in summary
    assert "failed" in summary

    failures = monitoring.failure_report(tmp_store)
    assert "task=a" in failures
    assert "boom" in failures


def test_write_report_creates_file(tmp_store, tmp_path):
    def ok(ctx):
        return None

    wf = Workflow(workflow_id="demo2")
    wf.add_task(Task(task_id="a", func=ok))
    WorkflowExecutor(tmp_store).run(wf)

    out_path = tmp_path / "report.md"
    monitoring.write_report(tmp_store, str(out_path))
    content = out_path.read_text(encoding="utf-8")
    assert "PipelineOps Execution Report" in content
    assert "demo2" in content
