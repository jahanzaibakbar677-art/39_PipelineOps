# PipelineOps

A lightweight Python workflow orchestration engine. It schedules, executes,
monitors and manages dependent data-processing tasks using directed
acyclic graph (DAG) execution — not just a script runner.

## Why a DAG, not a script runner

A script runner just calls functions in a fixed order. PipelineOps instead:

- lets you declare tasks with explicit dependencies (`depends_on=[...]`)
- validates the resulting graph is actually a DAG and detects circular
  dependencies before anything executes
- computes a correct execution order from the graph (topological sort),
  including proper fan-in/fan-out (e.g. two independent extract tasks
  feeding a single transform task)
- tracks per-task state (`pending` → `running` → `success`/`failed`), with
  configurable retries, retry delay and timeouts
- skips downstream tasks whose dependencies didn't succeed, without
  crashing the run or losing history for the tasks that did succeed
- persists every workflow run and task run to SQLite for later inspection

## Project layout

```
39_PipelineOps/
├── src/pipelineops/       # the orchestration engine (reusable library)
│   ├── models.py          # Task, Workflow, TaskState, TaskRunResult
│   ├── dag.py              # cycle detection, topological sort, levels
│   ├── executor.py         # retries, timeouts, state tracking, persistence
│   ├── persistence.py      # SQLite-backed Store
│   ├── scheduler.py        # one-time + lightweight cron-like scheduling
│   ├── monitoring.py       # execution summaries & failure reports
│   ├── registry.py         # discovers the sample workflows below
│   └── cli.py               # `pipelineops` command-line interface
├── workflows/              # sample workflow DEFINITIONS (not the engine)
│   ├── retail_etl.py        # Example workflow 1 (see below)
│   └── reporting.py         # Example workflow 2 (see below)
├── sql/schema.sql           # SQLite schema (applied idempotently)
├── tests/                   # pytest suite (51 tests)
├── db/                      # SQLite databases (generated; gitignored)
├── logs/                    # structured run logs (generated; gitignored)
├── reports/                 # generated Markdown reports (gitignored)
└── requirements.txt, pyproject.toml, .gitignore
```

## Installation

```bash
pip install -r requirements.txt   # pytest, ruff (dev tools only — the
                                   # engine itself has zero runtime deps)
```

Requires Python 3.10+.

## Example workflows

### 1. `retail_etl` — retail ETL with fan-in

```
extract_customers   extract_orders
        \\                /
         \\              /
          transform_data
                |
          validate_data
                |
            load_data
```

Generates reproducible synthetic customers/orders (with deliberately
injected data-quality issues — missing emails, orphaned order
`customer_id`s), cleans/validates them, and loads the accepted rows into
`db/pipelineops.db` (`rt_customers`, `rt_orders`). `validate_data` has
`retries=1`; `load_data` has a 10s `timeout_seconds`.

### 2. `reporting` — depends on completed data-processing tasks

```
check_upstream_etl
     /         \\
revenue_by   top_customers
country          report
report
```

`check_upstream_etl` reads the orchestrator's own execution history and
fails if the most recent `retail_etl` run's `load_data` task did not
succeed — demonstrating a workflow that depends on another workflow's
data-processing output having completed, not just on in-memory state.
Both report tasks are skipped (not silently run on stale/missing data)
if that check fails.

Both workflows run with no external services — all data is synthetic and
generated in-process with a fixed seed.

## CLI usage

```bash
# List workflows and show their validated DAG order
python -m pipelineops.cli workflow list

# Run a workflow now
python -m pipelineops.cli workflow run retail_etl
python -m pipelineops.cli workflow run reporting

# Inspect history
python -m pipelineops.cli workflow history retail_etl --limit 5

# Schedule a recurring job (5-field cron: min hour dom mon dow)
python -m pipelineops.cli schedule add retail_etl --cron "0 2 * * *"

# Schedule a one-time job
python -m pipelineops.cli schedule add reporting --at "2026-12-01T09:00:00+00:00"

# List scheduled jobs
python -m pipelineops.cli schedule list

# Execute every job that is currently due (run by hand, from cron, etc.)
python -m pipelineops.cli schedule run-due

# Reports
python -m pipelineops.cli report summary
python -m pipelineops.cli report failures
python -m pipelineops.cli report write reports/etl_execution_report.md
```

All commands accept `--db path/to/file.db` to point at a different
SQLite database (default: `db/orchestrator.db`).

### Running without installing the package

```bash
PYTHONPATH=src:workflows python -m pipelineops.cli workflow run retail_etl
```

## Scheduling approach

No external scheduling library (e.g. `croniter`) is used. `scheduler.py`
implements a small, self-contained 5-field cron expression evaluator
(`*`, lists `1,2,3`, ranges `1-5`, and `*/step`) plus a brute-force
"next matching minute" search bounded to one year. This keeps the
dependency list empty and is easy to audit. The CLI's `schedule run-due`
checks `scheduled_jobs` in SQLite for anything due "now" (or an injected
`--now`, for demos/testing) and triggers it — it does not run as a
background daemon; wire it into cron/Task Scheduler/a simple loop as
needed.

## Persistence

SQLite (`db/orchestrator.db` by default) stores:

- `workflows` — registered workflow definitions
- `workflow_runs` — one row per execution, with state/duration
- `task_runs` — one row per task per run, with state, attempt count,
  duration and error text
- `scheduled_jobs` — one-time and recurring job definitions

Schema is in `sql/schema.sql`, applied idempotently
(`CREATE TABLE IF NOT EXISTS`) on every `Store` construction.

Sample workflow data itself lands in a separate `db/pipelineops.db`
(tables `rt_customers`, `rt_orders`) — kept apart from the orchestrator's
own bookkeeping database.

## Testing

```bash
ruff check .
pytest -v
```

Both were run for real in the build environment. Results:

- **Ruff:** all checks passed (0 issues).
- **Pytest:** 51/51 tests passed, covering:
  - DAG topological ordering, determinism, and fan-in/fan-out (`test_dag.py`)
  - Circular dependency detection, including self-loops (`test_dag.py`)
  - Task/Workflow model validation (`test_models.py`)
  - Task state transitions, retries (success-after-retry and
    retries-exhausted), timeouts, skip-on-upstream-failure, and that a
    failed/skipped branch doesn't stop an independent branch from
    completing (`test_executor.py`)
  - SQLite persistence round-trips for workflows, runs, task runs and
    scheduled jobs (`test_persistence.py`)
  - Cron expression parsing, matching and `next_after` search, plus
    one-time/"recurring" due-checks (`test_scheduler.py`)
  - Both sample workflows end to end, including idempotent reruns of
    `retail_etl` and the `reporting` workflow correctly skipping its
    report tasks when the upstream ETL never ran (`test_sample_workflows.py`)
  - Execution summaries and failure reports, including file output
    (`test_monitoring.py`)

A real CLI run was also executed against a fresh `db/orchestrator.db`:
`retail_etl` (5/5 tasks succeeded) and `reporting` (3/3 tasks succeeded)
were run manually, a cron schedule and a one-time schedule were
registered, `schedule run-due` correctly triggered the due one-time job,
and `report summary` / `report write` were verified against the
resulting history. Circular-dependency detection was also exercised
directly against a 3-node cycle and correctly raised
`DAGValidationError: Circular dependency detected: b -> a -> c -> b`.

## What's intentionally out of scope

- No distributed execution — tasks run in-process (with a thread-based
  timeout wrapper), matching the "lightweight" brief.
- No web UI — the CLI plus the SQLite database (inspectable with any
  SQLite browser) cover monitoring needs for a project of this size.
- `schedule run-due` is invoked on demand rather than running as an
  always-on daemon, keeping the system dependency-free and easy to test
  deterministically (see `--now` override).
