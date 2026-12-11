"""SQLite-backed persistence for workflow definitions and execution history.

All timestamps are stored as ISO-8601 UTC strings. JSON-serializable
columns (``params_json``, ``result_json``) use ``json.dumps`` /
``json.loads`` at the boundary so callers work with plain Python objects.
"""

from __future__ import annotations

import json
import sqlite3
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterator

_SCHEMA_PATH = Path(__file__).resolve().parent.parent.parent / "sql" / "schema.sql"


def utcnow_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


class Store:
    """Thin, dependency-free wrapper around a SQLite database file."""

    def __init__(self, db_path: str | Path):
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._conn = sqlite3.connect(self.db_path, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA foreign_keys = ON")
        self._apply_schema()

    def _apply_schema(self) -> None:
        schema_sql = _SCHEMA_PATH.read_text(encoding="utf-8")
        with self._conn:
            self._conn.executescript(schema_sql)

    @contextmanager
    def cursor(self) -> Iterator[sqlite3.Cursor]:
        cur = self._conn.cursor()
        try:
            yield cur
            self._conn.commit()
        except Exception:
            self._conn.rollback()
            raise
        finally:
            cur.close()

    def close(self) -> None:
        self._conn.close()

    # -- workflows -----------------------------------------------------
    def register_workflow(self, workflow_id: str, description: str, task_count: int) -> None:
        with self.cursor() as cur:
            cur.execute(
                """
                INSERT INTO workflows (workflow_id, description, task_count, registered_at)
                VALUES (?, ?, ?, ?)
                ON CONFLICT(workflow_id) DO UPDATE SET
                    description = excluded.description,
                    task_count = excluded.task_count
                """,
                (workflow_id, description, task_count, utcnow_iso()),
            )

    def list_workflows(self) -> list[sqlite3.Row]:
        with self.cursor() as cur:
            cur.execute("SELECT * FROM workflows ORDER BY workflow_id")
            return cur.fetchall()

    # -- workflow runs ---------------------------------------------------
    def create_workflow_run(
        self, workflow_id: str, trigger_type: str, params: dict[str, Any]
    ) -> int:
        with self.cursor() as cur:
            cur.execute(
                """
                INSERT INTO workflow_runs
                    (workflow_id, trigger_type, state, started_at, params_json)
                VALUES (?, ?, 'running', ?, ?)
                """,
                (workflow_id, trigger_type, utcnow_iso(), json.dumps(params)),
            )
            return int(cur.lastrowid)

    def finish_workflow_run(self, run_id: int, state: str, duration_seconds: float) -> None:
        with self.cursor() as cur:
            cur.execute(
                """
                UPDATE workflow_runs
                SET state = ?, ended_at = ?, duration_seconds = ?
                WHERE run_id = ?
                """,
                (state, utcnow_iso(), duration_seconds, run_id),
            )

    def get_workflow_run(self, run_id: int) -> sqlite3.Row | None:
        with self.cursor() as cur:
            cur.execute("SELECT * FROM workflow_runs WHERE run_id = ?", (run_id,))
            return cur.fetchone()

    def list_workflow_runs(
        self, workflow_id: str | None = None, limit: int = 20
    ) -> list[sqlite3.Row]:
        with self.cursor() as cur:
            if workflow_id:
                cur.execute(
                    """
                    SELECT * FROM workflow_runs
                    WHERE workflow_id = ?
                    ORDER BY run_id DESC LIMIT ?
                    """,
                    (workflow_id, limit),
                )
            else:
                cur.execute(
                    "SELECT * FROM workflow_runs ORDER BY run_id DESC LIMIT ?", (limit,)
                )
            return cur.fetchall()

    # -- task runs -------------------------------------------------------
    def create_task_run(self, run_id: int, task_id: str) -> int:
        with self.cursor() as cur:
            cur.execute(
                """
                INSERT INTO task_runs (run_id, task_id, state, attempts, started_at)
                VALUES (?, ?, 'running', 0, ?)
                """,
                (run_id, task_id, utcnow_iso()),
            )
            return int(cur.lastrowid)

    def finish_task_run(
        self,
        task_run_id: int,
        state: str,
        attempts: int,
        duration_seconds: float,
        error: str | None = None,
        result: Any = None,
    ) -> None:
        try:
            result_json = json.dumps(result)
        except TypeError:
            result_json = json.dumps(str(result))
        with self.cursor() as cur:
            cur.execute(
                """
                UPDATE task_runs
                SET state = ?, attempts = ?, ended_at = ?, duration_seconds = ?,
                    error = ?, result_json = ?
                WHERE task_run_id = ?
                """,
                (state, attempts, utcnow_iso(), duration_seconds, error, result_json, task_run_id),
            )

    def record_skipped_task(self, run_id: int, task_id: str, reason: str) -> None:
        with self.cursor() as cur:
            cur.execute(
                """
                INSERT INTO task_runs
                    (run_id, task_id, state, attempts, started_at, ended_at,
                     duration_seconds, error)
                VALUES (?, ?, 'skipped', 0, ?, ?, 0, ?)
                """,
                (run_id, task_id, utcnow_iso(), utcnow_iso(), reason),
            )

    def list_task_runs(self, run_id: int) -> list[sqlite3.Row]:
        with self.cursor() as cur:
            cur.execute(
                "SELECT * FROM task_runs WHERE run_id = ? ORDER BY task_run_id", (run_id,)
            )
            return cur.fetchall()

    def list_failed_task_runs(self, limit: int = 50) -> list[sqlite3.Row]:
        with self.cursor() as cur:
            cur.execute(
                """
                SELECT tr.*, wr.workflow_id
                FROM task_runs tr
                JOIN workflow_runs wr ON wr.run_id = tr.run_id
                WHERE tr.state = 'failed'
                ORDER BY tr.task_run_id DESC
                LIMIT ?
                """,
                (limit,),
            )
            return cur.fetchall()

    # -- scheduled jobs ----------------------------------------------------
    def add_scheduled_job(
        self,
        workflow_id: str,
        schedule_type: str,
        schedule_value: str,
        params: dict[str, Any] | None,
        next_run_at: str | None,
    ) -> int:
        with self.cursor() as cur:
            cur.execute(
                """
                INSERT INTO scheduled_jobs
                    (workflow_id, schedule_type, schedule_value, params_json,
                     enabled, next_run_at, created_at)
                VALUES (?, ?, ?, ?, 1, ?, ?)
                """,
                (
                    workflow_id,
                    schedule_type,
                    schedule_value,
                    json.dumps(params or {}),
                    next_run_at,
                    utcnow_iso(),
                ),
            )
            return int(cur.lastrowid)

    def list_scheduled_jobs(self, enabled_only: bool = False) -> list[sqlite3.Row]:
        with self.cursor() as cur:
            if enabled_only:
                cur.execute("SELECT * FROM scheduled_jobs WHERE enabled = 1 ORDER BY job_id")
            else:
                cur.execute("SELECT * FROM scheduled_jobs ORDER BY job_id")
            return cur.fetchall()

    def update_job_after_run(
        self, job_id: int, last_run_at: str, next_run_at: str | None, enabled: bool
    ) -> None:
        with self.cursor() as cur:
            cur.execute(
                """
                UPDATE scheduled_jobs
                SET last_run_at = ?, next_run_at = ?, enabled = ?
                WHERE job_id = ?
                """,
                (last_run_at, next_run_at, 1 if enabled else 0, job_id),
            )

    def disable_job(self, job_id: int) -> None:
        with self.cursor() as cur:
            cur.execute("UPDATE scheduled_jobs SET enabled = 0 WHERE job_id = ?", (job_id,))
