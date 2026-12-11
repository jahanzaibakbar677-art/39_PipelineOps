import sqlite3

import reporting
import retail_etl
from pipelineops.executor import WorkflowExecutor
from pipelineops.models import TaskState, WorkflowRunState
from pipelineops.persistence import Store


def test_retail_etl_runs_end_to_end(tmp_store, tmp_path, monkeypatch):
    db_path = tmp_path / "retail.db"
    monkeypatch.setattr(retail_etl, "DB_PATH", db_path)

    workflow = retail_etl.build_workflow()
    report = WorkflowExecutor(tmp_store).run(
        workflow, params={"extract_customers": {"num_customers": 10, "seed": 1}}
    )

    assert report.state == WorkflowRunState.SUCCESS
    assert all(r.state == TaskState.SUCCESS for r in report.task_results.values())

    conn = sqlite3.connect(db_path)
    try:
        customer_count = conn.execute("SELECT COUNT(*) FROM rt_customers").fetchone()[0]
        order_count = conn.execute("SELECT COUNT(*) FROM rt_orders").fetchone()[0]
    finally:
        conn.close()
    assert customer_count > 0
    assert order_count > 0


def test_retail_etl_rerun_is_idempotent(tmp_store, tmp_path, monkeypatch):
    db_path = tmp_path / "retail.db"
    monkeypatch.setattr(retail_etl, "DB_PATH", db_path)
    workflow = retail_etl.build_workflow()

    WorkflowExecutor(tmp_store).run(workflow)
    conn = sqlite3.connect(db_path)
    first_count = conn.execute("SELECT COUNT(*) FROM rt_orders").fetchone()[0]
    conn.close()

    WorkflowExecutor(tmp_store).run(workflow)
    conn = sqlite3.connect(db_path)
    second_count = conn.execute("SELECT COUNT(*) FROM rt_orders").fetchone()[0]
    conn.close()

    assert first_count == second_count  # same seed => same synthetic data => no duplication


def test_reporting_workflow_depends_on_successful_etl(tmp_path, monkeypatch):
    orchestrator_db = tmp_path / "orchestrator.db"
    retail_db = tmp_path / "retail.db"
    monkeypatch.setattr(retail_etl, "DB_PATH", retail_db)
    monkeypatch.setattr(reporting, "DB_PATH", retail_db)

    store = Store(orchestrator_db)
    try:
        etl_report = WorkflowExecutor(store).run(retail_etl.build_workflow())
        assert etl_report.state == WorkflowRunState.SUCCESS

        reporting_workflow = reporting.build_workflow()
        rep_report = WorkflowExecutor(store).run(
            reporting_workflow,
            params={"check_upstream_etl": {"orchestrator_db": str(orchestrator_db)}},
        )
        assert rep_report.state == WorkflowRunState.SUCCESS
        assert rep_report.task_results["revenue_by_country_report"].state == TaskState.SUCCESS
        assert rep_report.task_results["top_customers_report"].state == TaskState.SUCCESS
    finally:
        store.close()


def test_reporting_workflow_skips_reports_if_etl_never_ran(tmp_path, monkeypatch):
    orchestrator_db = tmp_path / "orchestrator.db"
    retail_db = tmp_path / "retail.db"
    monkeypatch.setattr(reporting, "DB_PATH", retail_db)

    store = Store(orchestrator_db)
    try:
        reporting_workflow = reporting.build_workflow()
        rep_report = WorkflowExecutor(store).run(
            reporting_workflow,
            params={"check_upstream_etl": {"orchestrator_db": str(orchestrator_db)}},
        )
        assert rep_report.state == WorkflowRunState.FAILED
        assert rep_report.task_results["check_upstream_etl"].state == TaskState.FAILED
        assert rep_report.task_results["revenue_by_country_report"].state == TaskState.SKIPPED
        assert rep_report.task_results["top_customers_report"].state == TaskState.SKIPPED
    finally:
        store.close()
