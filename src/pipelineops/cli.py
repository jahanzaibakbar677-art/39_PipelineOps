"""Command-line interface for PipelineOps.

Subcommands
-----------
workflow list                         list known workflow definitions
workflow run <id>                     run a workflow immediately
workflow history <id>                 show recent runs for a workflow
schedule add <id> --cron "EXPR"       register a recurring schedule
schedule add <id> --at ISO_DATETIME   register a one-time schedule
schedule list                         list all scheduled jobs
schedule run-due                      execute every job that is currently due
report summary                        print an execution summary
report failures                       print a failure report
report write <path>                   write a combined Markdown report
"""

from __future__ import annotations

import argparse
import sys
from datetime import datetime, timezone
from pathlib import Path

from pipelineops import dag, monitoring, registry
from pipelineops.executor import WorkflowExecutor
from pipelineops.logging_utils import get_logger
from pipelineops.persistence import Store
from pipelineops.scheduler import CronSchedule, is_due, next_run_for_cron

PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent
DEFAULT_DB_PATH = PROJECT_ROOT / "db" / "orchestrator.db"

logger = get_logger(__name__)


def _get_store(args: argparse.Namespace) -> Store:
    return Store(args.db)


def cmd_workflow_list(args: argparse.Namespace) -> int:
    for wid in registry.available_workflow_ids():
        workflow = registry.load_workflow(wid)
        try:
            order = dag.topological_order(workflow)
            status = f"valid DAG, {len(order)} task(s): {' -> '.join(order)}"
        except dag.DAGValidationError as exc:
            status = f"INVALID: {exc}"
        print(f"{wid}: {workflow.description}")
        print(f"    {status}")
    return 0


def cmd_workflow_run(args: argparse.Namespace) -> int:
    store = _get_store(args)
    try:
        workflow = registry.load_workflow(args.workflow_id)
        executor = WorkflowExecutor(store)
        report = executor.run(workflow, trigger_type="manual")
        print(f"Run #{report.run_id} ({report.workflow_id}): {report.state.value}")
        for task_id, result in report.task_results.items():
            print(
                f"  - {task_id:<28} {result.state.value:<8} "
                f"attempts={result.attempts} duration={result.duration_seconds:.3f}s"
                + (f" error={result.error}" if result.error else "")
            )
        return 0 if report.succeeded else 1
    finally:
        store.close()


def cmd_workflow_history(args: argparse.Namespace) -> int:
    store = _get_store(args)
    try:
        print(monitoring.workflow_summary(store, workflow_id=args.workflow_id, limit=args.limit))
        return 0
    finally:
        store.close()


def cmd_schedule_add(args: argparse.Namespace) -> int:
    store = _get_store(args)
    try:
        registry.load_workflow(args.workflow_id)  # validates it exists
        if args.cron:
            CronSchedule.parse(args.cron)  # validates syntax up front
            next_run = next_run_for_cron(args.cron)
            job_id = store.add_scheduled_job(
                args.workflow_id,
                "cron",
                args.cron,
                params=None,
                next_run_at=next_run.isoformat() if next_run else None,
            )
            print(f"Scheduled job #{job_id}: {args.workflow_id} @ cron '{args.cron}' "
                  f"(next run: {next_run})")
        elif args.at:
            run_at = datetime.fromisoformat(args.at)
            job_id = store.add_scheduled_job(
                args.workflow_id, "once", run_at.isoformat(), params=None, next_run_at=None
            )
            print(f"Scheduled job #{job_id}: {args.workflow_id} once @ {run_at.isoformat()}")
        else:
            print("Error: provide either --cron or --at", file=sys.stderr)
            return 2
        return 0
    finally:
        store.close()


def cmd_schedule_list(args: argparse.Namespace) -> int:
    store = _get_store(args)
    try:
        jobs = store.list_scheduled_jobs()
        if not jobs:
            print("No scheduled jobs.")
            return 0
        for job in jobs:
            print(
                f"#{job['job_id']} | {job['workflow_id']:<16} | {job['schedule_type']:<5} | "
                f"{job['schedule_value']:<24} | enabled={bool(job['enabled'])} | "
                f"next_run_at={job['next_run_at']} | last_run_at={job['last_run_at']}"
            )
        return 0
    finally:
        store.close()


def cmd_schedule_run_due(args: argparse.Namespace) -> int:
    store = _get_store(args)
    try:
        now = datetime.fromisoformat(args.now) if args.now else datetime.now(timezone.utc)
        jobs = store.list_scheduled_jobs(enabled_only=True)
        triggered = 0
        for job in jobs:
            if not is_due(job["schedule_type"], job["schedule_value"], job["next_run_at"], now):
                continue
            workflow = registry.load_workflow(job["workflow_id"])
            executor = WorkflowExecutor(store)
            report = executor.run(workflow, trigger_type="scheduled")
            print(f"Triggered job #{job['job_id']} -> run #{report.run_id}: {report.state.value}")
            triggered += 1

            still_enabled = job["schedule_type"] == "cron"
            next_run_at = None
            if job["schedule_type"] == "cron":
                nxt = next_run_for_cron(job["schedule_value"], now)
                next_run_at = nxt.isoformat() if nxt else None
            store.update_job_after_run(
                job["job_id"], now.isoformat(), next_run_at, still_enabled
            )
        if triggered == 0:
            print("No jobs due.")
        return 0
    finally:
        store.close()


def cmd_report_summary(args: argparse.Namespace) -> int:
    store = _get_store(args)
    try:
        print(monitoring.workflow_summary(store, workflow_id=args.workflow_id, limit=args.limit))
        return 0
    finally:
        store.close()


def cmd_report_failures(args: argparse.Namespace) -> int:
    store = _get_store(args)
    try:
        print(monitoring.failure_report(store, limit=args.limit))
        return 0
    finally:
        store.close()


def cmd_report_write(args: argparse.Namespace) -> int:
    store = _get_store(args)
    try:
        monitoring.write_report(store, args.path, workflow_id=args.workflow_id)
        print(f"Report written to {args.path}")
        return 0
    finally:
        store.close()


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="pipelineops", description=__doc__)
    parser.add_argument(
        "--db", default=str(DEFAULT_DB_PATH), help="Path to the SQLite database file"
    )
    sub = parser.add_subparsers(dest="command", required=True)

    wf = sub.add_parser("workflow", help="Inspect and run workflows")
    wf_sub = wf.add_subparsers(dest="workflow_command", required=True)

    wf_list = wf_sub.add_parser("list", help="List available workflows")
    wf_list.set_defaults(func=cmd_workflow_list)

    wf_run = wf_sub.add_parser("run", help="Run a workflow now")
    wf_run.add_argument("workflow_id")
    wf_run.set_defaults(func=cmd_workflow_run)

    wf_hist = wf_sub.add_parser("history", help="Show recent runs for a workflow")
    wf_hist.add_argument("workflow_id")
    wf_hist.add_argument("--limit", type=int, default=10)
    wf_hist.set_defaults(func=cmd_workflow_history)

    sch = sub.add_parser("schedule", help="Manage scheduled jobs")
    sch_sub = sch.add_subparsers(dest="schedule_command", required=True)

    sch_add = sch_sub.add_parser("add", help="Register a scheduled job")
    sch_add.add_argument("workflow_id")
    sch_add.add_argument("--cron", help="5-field cron expression (min hour dom mon dow)")
    sch_add.add_argument("--at", help="ISO-8601 datetime for a one-time run")
    sch_add.set_defaults(func=cmd_schedule_add)

    sch_list = sch_sub.add_parser("list", help="List scheduled jobs")
    sch_list.set_defaults(func=cmd_schedule_list)

    sch_run_due = sch_sub.add_parser("run-due", help="Execute every job that is currently due")
    sch_run_due.add_argument(
        "--now", help="Override 'now' with an ISO-8601 datetime (testing/demo use)"
    )
    sch_run_due.set_defaults(func=cmd_schedule_run_due)

    rep = sub.add_parser("report", help="Execution summaries and failure reports")
    rep_sub = rep.add_subparsers(dest="report_command", required=True)

    rep_summary = rep_sub.add_parser("summary", help="Print an execution summary")
    rep_summary.add_argument("--workflow-id", dest="workflow_id", default=None)
    rep_summary.add_argument("--limit", type=int, default=10)
    rep_summary.set_defaults(func=cmd_report_summary)

    rep_failures = rep_sub.add_parser("failures", help="Print a failure report")
    rep_failures.add_argument("--limit", type=int, default=50)
    rep_failures.set_defaults(func=cmd_report_failures)

    rep_write = rep_sub.add_parser("write", help="Write a combined Markdown report")
    rep_write.add_argument("path")
    rep_write.add_argument("--workflow-id", dest="workflow_id", default=None)
    rep_write.set_defaults(func=cmd_report_write)

    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    return args.func(args)


if __name__ == "__main__":
    sys.exit(main())
