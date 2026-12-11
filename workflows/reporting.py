"""Sample workflow 2: a reporting workflow that depends on the retail ETL
workflow's data-processing tasks having completed successfully.

    check_upstream_etl
       /          \\
  revenue_by      top_customers
  country_report  report

``check_upstream_etl`` inspects the persisted execution history for the
most recent ``retail_etl`` run and fails loudly if that run (and
specifically its ``load_data`` task) did not succeed, which causes both
report tasks to be skipped rather than silently emitting bogus numbers.
This demonstrates cross-workflow dependency management on top of the
single-workflow DAG engine.
"""

from __future__ import annotations

import sqlite3
from pathlib import Path
from typing import Any

from pipelineops.models import Task, Workflow
from pipelineops.persistence import Store

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DB_PATH = PROJECT_ROOT / "db" / "pipelineops.db"
ORCHESTRATOR_DB_PATH = PROJECT_ROOT / "db" / "orchestrator.db"


def check_upstream_etl(context: dict[str, Any]) -> dict[str, Any]:
    """Verify the most recent ``retail_etl`` run's ``load_data`` task succeeded."""
    params = context["params"]
    orchestrator_db = params.get("orchestrator_db", str(ORCHESTRATOR_DB_PATH))

    store = Store(orchestrator_db)
    try:
        runs = store.list_workflow_runs(workflow_id="retail_etl", limit=1)
        if not runs:
            raise RuntimeError("No retail_etl run found; run it before reporting")
        latest_run = runs[0]
        task_runs = {tr["task_id"]: tr for tr in store.list_task_runs(latest_run["run_id"])}
        load_task = task_runs.get("load_data")
        if load_task is None or load_task["state"] != "success":
            raise RuntimeError(
                f"retail_etl run #{latest_run['run_id']} did not complete "
                f"load_data successfully (state="
                f"{load_task['state'] if load_task else 'missing'})"
            )
    finally:
        store.close()

    return {"retail_etl_run_id": latest_run["run_id"], "source_db": str(DB_PATH)}


def revenue_by_country_report(context: dict[str, Any]) -> dict[str, Any]:
    conn = sqlite3.connect(DB_PATH)
    try:
        rows = conn.execute(
            """
            SELECT c.country, COUNT(o.order_id) AS order_count, ROUND(SUM(o.amount), 2) AS revenue
            FROM rt_orders o
            JOIN rt_customers c ON c.customer_id = o.customer_id
            WHERE o.status = 'completed'
            GROUP BY c.country
            ORDER BY revenue DESC
            """
        ).fetchall()
    finally:
        conn.close()
    return {"revenue_by_country": [dict(zip(("country", "order_count", "revenue"), r)) for r in rows]}


def top_customers_report(context: dict[str, Any]) -> dict[str, Any]:
    params = context["params"]
    top_n = int(params.get("top_n", 5))

    conn = sqlite3.connect(DB_PATH)
    try:
        rows = conn.execute(
            """
            SELECT c.customer_id, c.name, ROUND(SUM(o.amount), 2) AS total_spent
            FROM rt_orders o
            JOIN rt_customers c ON c.customer_id = o.customer_id
            WHERE o.status = 'completed'
            GROUP BY c.customer_id
            ORDER BY total_spent DESC
            LIMIT ?
            """,
            (top_n,),
        ).fetchall()
    finally:
        conn.close()
    return {
        "top_customers": [
            dict(zip(("customer_id", "name", "total_spent"), r)) for r in rows
        ]
    }


def build_workflow() -> Workflow:
    workflow = Workflow(
        workflow_id="reporting",
        description=(
            "Reporting workflow: verifies the retail ETL run succeeded, then "
            "computes revenue-by-country and top-customer reports from its output."
        ),
    )
    workflow.add_task(Task(task_id="check_upstream_etl", func=check_upstream_etl))
    workflow.add_task(
        Task(
            task_id="revenue_by_country_report",
            func=revenue_by_country_report,
            depends_on=["check_upstream_etl"],
        )
    )
    workflow.add_task(
        Task(
            task_id="top_customers_report",
            func=top_customers_report,
            depends_on=["check_upstream_etl"],
            params={"top_n": 5},
        )
    )
    return workflow
