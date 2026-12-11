"""Execution summaries and failure reports built from persisted history."""

from __future__ import annotations

from datetime import datetime, timezone

from pipelineops.persistence import Store


def _fmt(row) -> dict:
    return {k: row[k] for k in row.keys()}


def workflow_summary(store: Store, workflow_id: str | None = None, limit: int = 10) -> str:
    """Render a human-readable summary of recent workflow runs."""
    runs = store.list_workflow_runs(workflow_id=workflow_id, limit=limit)
    lines = [f"Execution Summary (most recent {len(runs)} run(s))", "=" * 60]
    if not runs:
        lines.append("No runs recorded yet.")
        return "\n".join(lines)

    for run in runs:
        run = _fmt(run)
        task_runs = store.list_task_runs(run["run_id"])
        state_counts: dict[str, int] = {}
        for tr in task_runs:
            state_counts[tr["state"]] = state_counts.get(tr["state"], 0) + 1
        counts_str = ", ".join(f"{k}={v}" for k, v in sorted(state_counts.items()))
        duration = run["duration_seconds"]
        duration_str = f"{duration:.3f}s" if duration is not None else "n/a"
        lines.append(
            f"Run #{run['run_id']:>4} | {run['workflow_id']:<20} | "
            f"{run['state']:<16} | started {run['started_at']} | "
            f"duration {duration_str} | tasks: {counts_str or 'none'}"
        )
    return "\n".join(lines)


def failure_report(store: Store, limit: int = 50) -> str:
    """Render a human-readable report of the most recent task failures."""
    failures = store.list_failed_task_runs(limit=limit)
    lines = [f"Failure Report (most recent {len(failures)} failure(s))", "=" * 60]
    if not failures:
        lines.append("No task failures recorded.")
        return "\n".join(lines)

    for f in failures:
        f = _fmt(f)
        lines.append(
            f"Run #{f['run_id']} | workflow={f['workflow_id']} | task={f['task_id']} | "
            f"attempts={f['attempts']} | ended_at={f['ended_at']}"
        )
        lines.append(f"    error: {f['error']}")
    return "\n".join(lines)


def write_report(store: Store, path: str, workflow_id: str | None = None) -> None:
    """Write a combined Markdown execution/failure report to ``path``."""
    generated_at = datetime.now(timezone.utc).isoformat(timespec="seconds")
    summary = workflow_summary(store, workflow_id=workflow_id, limit=20)
    failures = failure_report(store, limit=20)

    content = (
        f"# PipelineOps Execution Report\n\n"
        f"Generated: {generated_at}\n\n"
        f"## Workflow Run Summary\n\n```\n{summary}\n```\n\n"
        f"## Failure Report\n\n```\n{failures}\n```\n"
    )
    with open(path, "w", encoding="utf-8") as fh:
        fh.write(content)
