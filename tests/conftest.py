"""Shared fixtures: deterministic clock and service wired to a temp database."""

from __future__ import annotations

import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from app.config import Settings  # noqa: E402
from app.db import Database  # noqa: E402
from app.service import ClearanceService  # noqa: E402


class FakeClock:
    """Deterministic wall clock plus a separate monotonic timeline."""

    def __init__(self, start: datetime | None = None) -> None:
        self._now = start or datetime(2026, 12, 6, 14, 30, 30, tzinfo=timezone.utc)
        self._mono = 0.0

    def now(self) -> datetime:
        return self._now

    def advance(self, seconds: float) -> None:
        self._now += timedelta(seconds=seconds)
        self._mono += seconds

    def monotonic(self) -> float:
        return self._mono


@pytest.fixture()
def clock() -> FakeClock:
    return FakeClock()


@pytest.fixture()
def settings(tmp_path) -> Settings:
    return Settings(
        database_path=str(tmp_path / "clearance.db"),
        max_error_ratio=__import__("decimal").Decimal("0.05"),
        max_wait_seconds=60.0,
        poll_interval_seconds=0.25,
    )


@pytest.fixture()
def database(settings) -> Database:
    db = Database(settings.database_path, settings.sqlite_busy_timeout_ms)
    db.initialize()
    return db


@pytest.fixture()
def service(settings, database, clock) -> ClearanceService:
    return ClearanceService(
        settings,
        database,
        clock=clock.now,
        monotonic=clock.monotonic,
        sleep=clock.advance,
    )


@pytest.fixture()
def minute_of():
    def _minute_of(epoch_datetime: datetime) -> datetime:
        return epoch_datetime.astimezone(timezone.utc).replace(second=0, microsecond=0)

    return _minute_of
