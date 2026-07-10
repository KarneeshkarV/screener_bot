"""In-process registry of scheduled-job runs backing the /status watchdog.

Each scheduled job records its last run time and outcome here; ``/status``
reads the registry to show per-job freshness and an overdue flag. State is
in-memory only — timestamps only matter within a running process, and a
restart simply resets the baseline to the registration time.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, time, timedelta
from threading import Lock
from zoneinfo import ZoneInfo

# A job is overdue once it has gone ~1.5x its expected interval without a run.
OVERDUE_FACTOR = 1.5
# Cron-style jobs get a fixed grace period past their scheduled time instead:
# their "interval" (a day or a week) is far larger than any sane lateness.
CRON_GRACE = timedelta(minutes=30)


@dataclass
class JobStatus:
    """Snapshot of one job for /status."""

    name: str
    schedule: str
    last_run: datetime | None
    last_ok: bool | None
    overdue: bool


@dataclass
class _Job:
    schedule: str
    interval: timedelta | None = None
    times: list[time] | None = None
    tz: ZoneInfo | None = None
    days: tuple[int, ...] | None = None  # date.weekday() values; None = every day
    registered_at: datetime | None = None
    last_run: datetime | None = None
    last_ok: bool | None = None


class JobWatchdog:
    """Track last-run time and outcome for every scheduled job."""

    def __init__(
        self, timezone: str, now: Callable[[], datetime] | None = None
    ) -> None:
        self._tz = ZoneInfo(timezone)
        self._now = now or (lambda: datetime.now(self._tz))
        self._jobs: dict[str, _Job] = {}
        self._lock = Lock()

    def register_interval(self, name: str, interval_seconds: float) -> None:
        """Register a repeating job that should run every ``interval_seconds``."""
        minutes = interval_seconds / 60
        with self._lock:
            self._jobs[name] = _Job(
                schedule=f"every {minutes:g}m",
                interval=timedelta(seconds=interval_seconds),
                registered_at=self._now(),
            )

    def register_cron(
        self,
        name: str,
        times: list[str],
        timezone: str | None = None,
        days: tuple[int, ...] | None = None,
    ) -> None:
        """Register a daily/weekly job running at ``times`` (HH:MM, local).

        ``days`` uses ``date.weekday()`` numbering (0=Monday) and defaults to
        every day, matching the job queue's ``run_daily``.
        """
        tz = ZoneInfo(timezone) if timezone else self._tz
        parsed = []
        for item in times:
            hour, minute = (int(part) for part in item.split(":"))
            parsed.append(time(hour=hour, minute=minute))
        label = (
            "daily at " + ", ".join(times) if days is None else f"weekly at {times[0]}"
        )
        with self._lock:
            self._jobs[name] = _Job(
                schedule=label,
                times=parsed,
                tz=tz,
                days=days,
                registered_at=self._now(),
            )

    def record(self, name: str, ok: bool) -> None:
        """Record a completed run; unknown names register implicitly."""
        with self._lock:
            job = self._jobs.get(name)
            if job is None:
                job = _Job(schedule="unscheduled", registered_at=self._now())
                self._jobs[name] = job
            job.last_run = self._now()
            job.last_ok = ok

    def statuses(self) -> list[JobStatus]:
        now = self._now()
        with self._lock:
            return [
                JobStatus(
                    name=name,
                    schedule=job.schedule,
                    last_run=job.last_run,
                    last_ok=job.last_ok,
                    overdue=self._overdue(job, now),
                )
                for name, job in self._jobs.items()
            ]

    def _overdue(self, job: _Job, now: datetime) -> bool:
        if job.interval is not None:
            baseline = job.last_run or job.registered_at
            if baseline is None:
                return False
            return now - baseline > job.interval * OVERDUE_FACTOR
        if job.times:
            due = self._previous_due(job, now)
            if due is None:
                return False
            if job.registered_at is not None and job.registered_at > due:
                # Scheduled after the slot passed; first chance is the next one.
                return False
            if job.last_run is not None and job.last_run >= due:
                return False
            return now - due > CRON_GRACE
        return False

    def _previous_due(self, job: _Job, now: datetime) -> datetime | None:
        """Most recent scheduled occurrence at or before ``now``."""
        assert job.times is not None and job.tz is not None
        local_now = now.astimezone(job.tz)
        best: datetime | None = None
        for offset in range(8):  # covers weekly schedules
            day = (local_now - timedelta(days=offset)).date()
            if job.days is not None and day.weekday() not in job.days:
                continue
            for slot in job.times:
                candidate = datetime.combine(day, slot, tzinfo=job.tz)
                if candidate <= local_now and (best is None or candidate > best):
                    best = candidate
        return best
