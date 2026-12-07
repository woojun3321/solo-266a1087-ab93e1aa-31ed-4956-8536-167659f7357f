"""Service-level tests: revision booking, waiting, atomic grant, restart."""

from datetime import timedelta
from decimal import Decimal

import pytest

from app.db import Database
from app.domain import iso_minute, last_complete_minutes
from app.service import ClearanceService


def _seed(service, clock, *, requests=100, errors=0, revision=1, skip=()):
    minutes = last_complete_minutes(clock.now(), service.settings.window_minutes)
    for gateway in service.settings.gateway_ids:
        for minute in minutes:
            if (gateway, minute) in skip:
                continue
            service.ingest(
                gateway_id=gateway,
                minute=datetime_from_epoch(minute),
                revision=revision,
                requests=requests,
                errors=errors,
            )
    return minutes


def datetime_from_epoch(epoch: int):
    from datetime import datetime, timezone

    return datetime.fromtimestamp(epoch, tz=timezone.utc)


def test_retry_with_equal_or_lower_revision_is_ignored(service, clock):
    minute = datetime_from_epoch(last_complete_minutes(clock.now(), 5)[-1])
    accepted, rev = service.ingest(
        gateway_id="gateway-a", minute=minute, revision=5, requests=10, errors=1
    )
    assert (accepted, rev) == (True, 5)
    accepted, rev = service.ingest(
        gateway_id="gateway-a", minute=minute, revision=5, requests=999, errors=999
    )
    assert (accepted, rev) == (False, 5)
    accepted, rev = service.ingest(
        gateway_id="gateway-a", minute=minute, revision=4, requests=999, errors=999
    )
    assert (accepted, rev) == (False, 5)
    # A newer revision replaces the stored payload.
    accepted, rev = service.ingest(
        gateway_id="gateway-a", minute=minute, revision=6, requests=20, errors=2
    )
    assert (accepted, rev) == (True, 6)
    rows = service.db.fetch_reports([int(minute.timestamp())], ["gateway-a"])
    assert rows[0].request_count == 20 and rows[0].revision == 6


def test_unknown_gateway_and_bad_reports_rejected(service, clock):
    minute = datetime_from_epoch(last_complete_minutes(clock.now(), 5)[-1])
    with pytest.raises(Exception):
        service.ingest(
            gateway_id="gateway-c", minute=minute, revision=1, requests=1, errors=0
        )
    with pytest.raises(Exception):
        service.ingest(
            gateway_id="gateway-a", minute=minute, revision=1, requests=1, errors=2
        )
    # Non-boundary and future minutes are rejected.
    with pytest.raises(Exception):
        service.ingest(
            gateway_id="gateway-a",
            minute=minute.replace(second=30),
            revision=1,
            requests=1,
            errors=0,
        )


def test_clearance_granted_and_credential_signature(service, clock):
    _seed(service, clock, errors=3)
    outcome = service.request_clearance(release_id="rel-1")
    assert outcome.granted and outcome.http_status == 201
    assert outcome.clearance["credential"].startswith("rc1_")
    assert service.verify_credential("rel-1", outcome.clearance["credential"])
    assert not service.verify_credential("rel-1", "rc1_deadbeef")
    assert not service.verify_credential("rel-2", outcome.clearance["credential"])


def test_grant_records_highest_revision_per_gateway_minute(service, clock):
    minutes = _seed(service, clock, errors=0)
    # Late correction arrives with a higher revision before applying.
    service.ingest(
        gateway_id="gateway-a",
        minute=datetime_from_epoch(minutes[2]),
        revision=9,
        requests=10,
        errors=0,
    )
    outcome = service.request_clearance(release_id="rel-rev")
    revisions = outcome.clearance["revisions"]
    assert revisions["gateway-a"][iso_minute(minutes[2])] == 9
    assert revisions["gateway-b"][iso_minute(minutes[2])] == 1


def test_first_clearance_wins_on_reapply(service, clock):
    _seed(service, clock)
    first = service.request_clearance(release_id="rel-dup")
    second = service.request_clearance(release_id="rel-dup")
    assert first.outcome == "granted" and second.outcome == "existing"
    assert second.http_status == 200
    assert second.clearance["credential"] == first.clearance["credential"]


def test_zero_wait_defers_missing_reports(service, clock):
    _seed(service, clock, skip={("gateway-b", last_complete_minutes(clock.now(), 5)[-1])})
    outcome = service.request_clearance(release_id="rel-missing", wait_seconds=0)
    assert not outcome.granted
    assert outcome.outcome == "deferred"
    assert outcome.http_status == 409
    assert outcome.evaluation.reason == "missing_reports"


def test_wait_allows_late_report_to_complete_window(service, clock):
    minutes = last_complete_minutes(clock.now(), 5)
    missing_slot = ("gateway-b", minutes[-1])
    _seed(service, clock, skip={missing_slot})

    def late_report(_seconds):
        service.ingest(
            gateway_id="gateway-b",
            minute=datetime_from_epoch(missing_slot[1]),
            revision=1,
            requests=100,
            errors=0,
        )

    service.sleep = late_report
    outcome = service.request_clearance(release_id="rel-late", wait_seconds=10)
    assert outcome.granted
    # The window did not slide: it is still the same five minutes.
    assert outcome.clearance["window_start"] == minutes[0]
    assert outcome.clearance["window_end"] == minutes[-1]


def test_wait_is_capped_and_timed_out(service, clock):
    _seed(service, clock, skip={("gateway-b", last_complete_minutes(clock.now(), 5)[-1])})
    outcome = service.request_clearance(release_id="rel-timeout", wait_seconds=1000)
    assert not outcome.granted
    assert outcome.outcome == "timeout"
    # Wait budget was capped at the configured maximum.
    assert clock.monotonic() <= service.settings.max_wait_seconds + 1e-6


def test_window_is_fixed_at_arrival_even_if_time_moves(service, clock):
    minutes = _seed(service, clock, errors=0)
    clock.advance(120)  # two more minutes elapse; a re-request would slide it
    outcome = service.request_clearance(release_id="rel-fixed")
    # The seeded window is now in the past relative to the new clock, so the
    # latest window lacks data -> denied for missing reports, not granted.
    assert not outcome.granted
    assert outcome.evaluation.reason == "missing_reports"


def test_lookup_and_persistence_across_restart(settings, database, clock):
    service = ClearanceService(
        settings, database, clock=clock.now, monotonic=clock.monotonic, sleep=clock.advance
    )
    _seed(service, clock, errors=1)
    granted = service.request_clearance(release_id="rel-restart")
    assert granted.granted

    # Simulate a process restart: brand-new Database + service on the same file,
    # same clock so the stored window is still "current".
    fresh_db = Database(settings.database_path, settings.sqlite_busy_timeout_ms)
    fresh_db.initialize()
    restarted = ClearanceService(
        settings, fresh_db, clock=clock.now, monotonic=clock.monotonic, sleep=clock.advance
    )
    lookup = restarted.lookup("rel-restart")
    assert lookup is not None
    assert lookup.clearance["credential"] == granted.clearance["credential"]
    # Signing key persisted: the old credential still verifies after restart.
    assert restarted.verify_credential("rel-restart", granted.clearance["credential"])
    replay = restarted.request_clearance(release_id="rel-restart")
    assert replay.outcome == "existing"
    assert replay.clearance["credential"] == granted.clearance["credential"]


def test_prune_drops_reports_older_than_retention(service, clock):
    old_minute = last_complete_minutes(clock.now(), 5)[0] - 60 * 60 * 30
    service.ingest(
        gateway_id="gateway-a",
        minute=datetime_from_epoch(old_minute),
        revision=1,
        requests=5,
        errors=0,
    )
    assert service.db.fetch_reports([old_minute], ["gateway-a"]) == []
