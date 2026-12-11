"""Lightweight scheduling for one-time and recurring ("cron-like") workflows.

No external scheduling library is used. Recurring schedules use a small,
self-contained 5-field cron expression evaluator (minute hour day-of-month
month day-of-week, each supporting ``*``, lists, ranges and ``*/step``).
This keeps the dependency list empty and is documented here rather than
pulling in a package like ``croniter``.

The scheduler itself does not run as a background daemon; instead the CLI
exposes ``schedule run-due`` which checks ``scheduled_jobs`` for anything
due at "now" (or an injected time, for testability) and triggers it. This
is deliberately simple: it can be invoked by hand, from a cron job, or in
a simple loop, and it keeps persistence as the single source of truth.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone


class CronParseError(ValueError):
    pass


def _parse_field(expr: str, lo: int, hi: int) -> set[int]:
    values: set[int] = set()
    for part in expr.split(","):
        part = part.strip()
        if not part:
            raise CronParseError(f"Empty field segment in '{expr}'")

        step = 1
        if "/" in part:
            base, step_str = part.split("/", 1)
            try:
                step = int(step_str)
            except ValueError as exc:
                raise CronParseError(f"Invalid step in '{part}'") from exc
            if step <= 0:
                raise CronParseError(f"Step must be positive in '{part}'")
        else:
            base = part

        if base == "*":
            rng_lo, rng_hi = lo, hi
        elif "-" in base:
            a, b = base.split("-", 1)
            try:
                rng_lo, rng_hi = int(a), int(b)
            except ValueError as exc:
                raise CronParseError(f"Invalid range in '{part}'") from exc
        else:
            try:
                single = int(base)
            except ValueError as exc:
                raise CronParseError(f"Invalid value '{base}'") from exc
            rng_lo = rng_hi = single

        if not (lo <= rng_lo <= hi) or not (lo <= rng_hi <= hi) or rng_lo > rng_hi:
            raise CronParseError(f"Field value out of range [{lo}, {hi}] in '{part}'")

        values.update(range(rng_lo, rng_hi + 1, step))

    return values


@dataclass(frozen=True)
class CronSchedule:
    minutes: frozenset[int]
    hours: frozenset[int]
    days: frozenset[int]
    months: frozenset[int]
    weekdays: frozenset[int]  # 0=Monday .. 6=Sunday (Python's datetime.weekday())
    raw: str

    @classmethod
    def parse(cls, expression: str) -> "CronSchedule":
        fields = expression.split()
        if len(fields) != 5:
            raise CronParseError(
                f"Cron expression must have 5 fields (min hour dom mon dow), got '{expression}'"
            )
        minute, hour, dom, month, dow = fields
        # Accept both cron-native 0=Sunday..6=Saturday and normalize to
        # Python's 0=Monday..6=Sunday for weekday fields; cron's 7 also
        # means Sunday.
        dow_values = _parse_field(dow, 0, 7)
        dow_values = {0 if d == 7 else d for d in dow_values}
        python_weekdays = {(d - 1) % 7 for d in dow_values}  # cron Sun(0)->py Sun(6)

        return cls(
            minutes=frozenset(_parse_field(minute, 0, 59)),
            hours=frozenset(_parse_field(hour, 0, 23)),
            days=frozenset(_parse_field(dom, 1, 31)),
            months=frozenset(_parse_field(month, 1, 12)),
            weekdays=frozenset(python_weekdays),
            raw=expression,
        )

    def matches(self, dt: datetime) -> bool:
        return (
            dt.minute in self.minutes
            and dt.hour in self.hours
            and dt.day in self.days
            and dt.month in self.months
            and dt.weekday() in self.weekdays
        )

    def next_after(self, after: datetime, search_limit_minutes: int = 366 * 24 * 60) -> datetime | None:
        """Brute-force the next matching minute after ``after``.

        A full-year search bound keeps this bounded for pathological
        expressions (e.g. Feb 30th); 366*24*60 iterations is fast enough
        for scheduling use (sub-second in CPython).
        """
        candidate = (after + timedelta(minutes=1)).replace(second=0, microsecond=0)
        for _ in range(search_limit_minutes):
            if self.matches(candidate):
                return candidate
            candidate += timedelta(minutes=1)
        return None


def next_run_for_cron(expression: str, after: datetime | None = None) -> datetime | None:
    after = after or datetime.now(timezone.utc)
    return CronSchedule.parse(expression).next_after(after)


def is_due(
    schedule_type: str,
    schedule_value: str,
    next_run_at: str | None,
    now: datetime | None = None,
) -> bool:
    """Return True if a scheduled job should fire at ``now``.

    For ``once`` jobs, due means ``now >= schedule_value``. For ``cron``
    jobs, due means ``now >= next_run_at`` (the pre-computed next
    occurrence stored on the job).
    """
    now = now or datetime.now(timezone.utc)
    if schedule_type == "once":
        target = datetime.fromisoformat(schedule_value)
        return now >= target
    if schedule_type == "cron":
        if next_run_at is None:
            return False
        target = datetime.fromisoformat(next_run_at)
        return now >= target
    raise ValueError(f"Unknown schedule_type '{schedule_type}'")
