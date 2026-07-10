from __future__ import annotations

from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

from screener_bot.watchdog import JobWatchdog

TZ = ZoneInfo("Asia/Kolkata")


class _Clock:
    def __init__(self, start: datetime) -> None:
        self.now = start

    def __call__(self) -> datetime:
        return self.now

    def advance(self, **kwargs) -> None:
        self.now += timedelta(**kwargs)


def _watchdog(start: datetime) -> tuple[JobWatchdog, _Clock]:
    clock = _Clock(start)
    return JobWatchdog("Asia/Kolkata", now=clock), clock


def test_records_runs_and_outcomes() -> None:
    watchdog, clock = _watchdog(datetime(2026, 7, 10, 12, 0, tzinfo=TZ))
    watchdog.register_interval("alerts", 3600)
    watchdog.record("alerts", ok=True)
    (status,) = watchdog.statuses()
    assert status.name == "alerts"
    assert status.schedule == "every 60m"
    assert status.last_run == clock.now
    assert status.last_ok is True
    assert status.overdue is False

    watchdog.record("alerts", ok=False)
    (status,) = watchdog.statuses()
    assert status.last_ok is False


def test_unknown_job_registers_implicitly_on_record() -> None:
    watchdog, _ = _watchdog(datetime(2026, 7, 10, 12, 0, tzinfo=TZ))
    watchdog.record("adhoc", ok=True)
    (status,) = watchdog.statuses()
    assert status.name == "adhoc"
    assert status.schedule == "unscheduled"
    assert status.overdue is False


def test_interval_job_overdue_after_1_5x_interval() -> None:
    watchdog, clock = _watchdog(datetime(2026, 7, 10, 12, 0, tzinfo=TZ))
    watchdog.register_interval("alerts", 3600)

    # Within 1.5x of registration: not overdue even though it never ran.
    clock.advance(minutes=89)
    assert watchdog.statuses()[0].overdue is False

    # Past 1.5x with no run at all: overdue.
    clock.advance(minutes=2)
    assert watchdog.statuses()[0].overdue is True

    # A run resets the baseline.
    watchdog.record("alerts", ok=True)
    assert watchdog.statuses()[0].overdue is False
    clock.advance(minutes=91)
    assert watchdog.statuses()[0].overdue is True


def test_cron_job_overdue_after_missed_slot() -> None:
    watchdog, clock = _watchdog(datetime(2026, 7, 9, 12, 0, tzinfo=TZ))
    watchdog.register_cron("portfolio", ["06:00"])
    assert watchdog.statuses()[0].schedule == "daily at 06:00"

    # Next morning, shortly after the slot: still within grace.
    clock.now = datetime(2026, 7, 10, 6, 15, tzinfo=TZ)
    assert watchdog.statuses()[0].overdue is False

    # Past the 30-minute grace with no run: overdue.
    clock.now = datetime(2026, 7, 10, 6, 31, tzinfo=TZ)
    assert watchdog.statuses()[0].overdue is True

    # A run at/after the slot clears the flag until the next slot is missed.
    watchdog.record("portfolio", ok=True)
    clock.now = datetime(2026, 7, 10, 23, 0, tzinfo=TZ)
    assert watchdog.statuses()[0].overdue is False
    clock.now = datetime(2026, 7, 11, 6, 31, tzinfo=TZ)
    assert watchdog.statuses()[0].overdue is True


def test_cron_job_not_overdue_when_registered_after_slot() -> None:
    # Bot started at 07:00; the 06:00 slot was never this process's to run.
    watchdog, clock = _watchdog(datetime(2026, 7, 10, 7, 0, tzinfo=TZ))
    watchdog.register_cron("portfolio", ["06:00"])
    clock.now = datetime(2026, 7, 10, 12, 0, tzinfo=TZ)
    assert watchdog.statuses()[0].overdue is False
    # But the next day's missed slot does count.
    clock.now = datetime(2026, 7, 11, 6, 31, tzinfo=TZ)
    assert watchdog.statuses()[0].overdue is True


def test_cron_job_multiple_times_uses_most_recent_slot() -> None:
    watchdog, clock = _watchdog(datetime(2026, 7, 9, 12, 0, tzinfo=TZ))
    watchdog.register_cron("screener", ["16:00", "02:30"])
    watchdog.record("screener", ok=True)  # noon run predates the 16:00 slot

    # 16:40 same day: the 16:00 slot was missed (last run predates it).
    clock.now = datetime(2026, 7, 9, 16, 40, tzinfo=TZ)
    assert watchdog.statuses()[0].overdue is True

    watchdog.record("screener", ok=True)
    assert watchdog.statuses()[0].overdue is False

    # 03:10 next day: the 02:30 slot was missed.
    clock.now = datetime(2026, 7, 10, 3, 10, tzinfo=TZ)
    assert watchdog.statuses()[0].overdue is True


def test_weekly_cron_only_counts_configured_days() -> None:
    # 2026-07-12 is a Sunday (weekday 6).
    watchdog, clock = _watchdog(datetime(2026, 7, 6, 9, 0, tzinfo=TZ))
    watchdog.register_cron("weekly", ["10:00"], days=(6,))
    assert watchdog.statuses()[0].schedule == "weekly at 10:00"

    # Friday: the previous Sunday slot predates registration — not overdue.
    clock.now = datetime(2026, 7, 10, 12, 0, tzinfo=TZ)
    assert watchdog.statuses()[0].overdue is False

    # Sunday 10:45 with no run: overdue.
    clock.now = datetime(2026, 7, 12, 10, 45, tzinfo=TZ)
    assert watchdog.statuses()[0].overdue is True

    # Ran on Sunday; the following Wednesday is still fine.
    watchdog.record("weekly", ok=True)
    clock.now = datetime(2026, 7, 15, 12, 0, tzinfo=TZ)
    assert watchdog.statuses()[0].overdue is False


def test_cron_respects_job_timezone() -> None:
    # Job scheduled at 16:00 America/New_York; watchdog runs in IST.
    watchdog, clock = _watchdog(datetime(2026, 7, 10, 12, 0, tzinfo=TZ))
    watchdog.register_cron("us-job", ["16:00"], timezone="America/New_York")
    # 16:00 NY on 2026-07-10 (EDT) is 2026-07-11 01:30 IST.
    clock.now = datetime(2026, 7, 11, 1, 45, tzinfo=TZ)  # 16:15 NY — within grace
    assert watchdog.statuses()[0].overdue is False
    clock.now = datetime(2026, 7, 11, 2, 15, tzinfo=TZ)  # 16:45 NY — past grace
    assert watchdog.statuses()[0].overdue is True


def test_never_ran_status_fields() -> None:
    watchdog, _ = _watchdog(datetime(2026, 7, 10, 12, 0, tzinfo=TZ))
    watchdog.register_cron("portfolio", ["06:00"])
    (status,) = watchdog.statuses()
    assert status.last_run is None
    assert status.last_ok is None
