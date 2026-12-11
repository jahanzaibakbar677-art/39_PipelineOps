def test_register_workflow_upserts(tmp_store):
    tmp_store.register_workflow("w1", "first", 3)
    tmp_store.register_workflow("w1", "updated description", 5)
    rows = tmp_store.list_workflows()
    assert len(rows) == 1
    assert rows[0]["description"] == "updated description"
    assert rows[0]["task_count"] == 5


def test_workflow_run_lifecycle(tmp_store):
    tmp_store.register_workflow("w1", "test", 1)
    run_id = tmp_store.create_workflow_run("w1", "manual", {"a": 1})
    row = tmp_store.get_workflow_run(run_id)
    assert row["state"] == "running"

    tmp_store.finish_workflow_run(run_id, "success", 1.23)
    row = tmp_store.get_workflow_run(run_id)
    assert row["state"] == "success"
    assert row["duration_seconds"] == 1.23


def test_task_run_lifecycle(tmp_store):
    tmp_store.register_workflow("w1", "test", 1)
    run_id = tmp_store.create_workflow_run("w1", "manual", {})
    task_run_id = tmp_store.create_task_run(run_id, "task_a")
    tmp_store.finish_task_run(
        task_run_id, state="success", attempts=1, duration_seconds=0.5, result={"x": 1}
    )
    rows = tmp_store.list_task_runs(run_id)
    assert len(rows) == 1
    assert rows[0]["task_id"] == "task_a"
    assert rows[0]["state"] == "success"


def test_skipped_task_recorded_without_corrupting_history(tmp_store):
    tmp_store.register_workflow("w1", "test", 1)
    run_id = tmp_store.create_workflow_run("w1", "manual", {})
    task_run_id = tmp_store.create_task_run(run_id, "a")
    tmp_store.finish_task_run(task_run_id, state="failed", attempts=1, duration_seconds=0.1, error="boom")
    tmp_store.record_skipped_task(run_id, "b", "upstream failed")

    rows = tmp_store.list_task_runs(run_id)
    states = {r["task_id"]: r["state"] for r in rows}
    assert states == {"a": "failed", "b": "skipped"}


def test_list_failed_task_runs(tmp_store):
    tmp_store.register_workflow("w1", "test", 1)
    run_id = tmp_store.create_workflow_run("w1", "manual", {})
    task_run_id = tmp_store.create_task_run(run_id, "a")
    tmp_store.finish_task_run(task_run_id, state="failed", attempts=1, duration_seconds=0.1, error="boom")

    failures = tmp_store.list_failed_task_runs()
    assert len(failures) == 1
    assert failures[0]["task_id"] == "a"
    assert failures[0]["workflow_id"] == "w1"


def test_scheduled_jobs_roundtrip(tmp_store):
    tmp_store.register_workflow("w1", "test", 1)
    job_id = tmp_store.add_scheduled_job(
        "w1", "cron", "0 * * * *", params={"k": "v"}, next_run_at="2026-01-01T00:00:00+00:00"
    )
    jobs = tmp_store.list_scheduled_jobs()
    assert len(jobs) == 1
    assert jobs[0]["job_id"] == job_id
    assert jobs[0]["enabled"] == 1

    tmp_store.update_job_after_run(job_id, "2026-01-01T00:00:00+00:00", "2026-01-01T01:00:00+00:00", True)
    jobs = tmp_store.list_scheduled_jobs()
    assert jobs[0]["last_run_at"] == "2026-01-01T00:00:00+00:00"

    tmp_store.disable_job(job_id)
    jobs = tmp_store.list_scheduled_jobs(enabled_only=True)
    assert jobs == []
