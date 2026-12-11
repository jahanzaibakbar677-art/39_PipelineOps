from datetime import datetime, timezone

import pytest

from pipelineops.scheduler import CronParseError, CronSchedule, is_due, next_run_for_cron


def test_every_minute():
    sched = CronSchedule.parse("* * * * *")
    dt = datetime(2026, 1, 1, 12, 30, tzinfo=timezone.utc)
    assert sched.matches(dt)


def test_specific_hour_and_minute():
    sched = CronSchedule.parse("30 9 * * *")
    assert sched.matches(datetime(2026, 1, 1, 9, 30, tzinfo=timezone.utc))
    assert not sched.matches(datetime(2026, 1, 1, 9, 31, tzinfo=timezone.utc))
    assert not sched.matches(datetime(2026, 1, 1, 10, 30, tzinfo=timezone.utc))


def test_step_values():
    sched = CronSchedule.parse("*/15 * * * *")
    assert sched.minutes == frozenset({0, 15, 30, 45})


def test_list_and_range_values():
    sched = CronSchedule.parse("0 9,17 1-5 * *")
    assert sched.hours == frozenset({9, 17})
    assert sched.days == frozenset({1, 2, 3, 4, 5})


def test_weekday_field_monday_only():
    # cron dow: 1 = Monday
    sched = CronSchedule.parse("0 0 * * 1")
    monday = datetime(2026, 1, 5, 0, 0, tzinfo=timezone.utc)  # a Monday
    tuesday = datetime(2026, 1, 6, 0, 0, tzinfo=timezone.utc)
    assert monday.weekday() == 0
    assert sched.matches(monday)
    assert not sched.matches(tuesday)


def test_invalid_field_count_raises():
    with pytest.raises(CronParseError):
        CronSchedule.parse("* * * *")


def test_invalid_range_raises():
    with pytest.raises(CronParseError):
        CronSchedule.parse("99 * * * *")


def test_next_after_finds_future_occurrence():
    after = datetime(2026, 3, 1, 10, 0, tzinfo=timezone.utc)
    nxt = next_run_for_cron("0 12 * * *", after=after)
    assert nxt is not None
    assert nxt.hour == 12
    assert nxt.minute == 0
    assert nxt.date() == after.date()


def test_next_after_rolls_to_next_day():
    after = datetime(2026, 3, 1, 13, 0, tzinfo=timezone.utc)
    nxt = next_run_for_cron("0 12 * * *", after=after)
    assert nxt.date() > after.date()


def test_is_due_for_once_schedule():
    now = datetime(2026, 1, 1, 12, 0, tzinfo=timezone.utc)
    past = datetime(2026, 1, 1, 11, 0, tzinfo=timezone.utc).isoformat()
    future = datetime(2026, 1, 1, 13, 0, tzinfo=timezone.utc).isoformat()
    assert is_due("once", past, None, now=now)
    assert not is_due("once", future, None, now=now)


def test_is_due_for_cron_schedule():
    now = datetime(2026, 1, 1, 12, 0, tzinfo=timezone.utc)
    due_at = datetime(2026, 1, 1, 11, 59, tzinfo=timezone.utc).isoformat()
    not_due_at = datetime(2026, 1, 1, 12, 1, tzinfo=timezone.utc).isoformat()
    assert is_due("cron", "0 12 * * *", due_at, now=now)
    assert not is_due("cron", "0 12 * * *", not_due_at, now=now)


def test_is_due_unknown_type_raises():
    with pytest.raises(ValueError):
        is_due("weird", "x", None)
