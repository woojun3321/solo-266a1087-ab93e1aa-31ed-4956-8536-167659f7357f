"""Unit tests for the pure evaluation logic."""

from datetime import datetime, timedelta, timezone
from decimal import Decimal

from app.domain import (
    ReportRecord,
    evaluate,
    iso_minute,
    last_complete_minutes,
)


def _rows(minutes, gateway_ids=("gateway-a", "gateway-b"), requests=100, errors=0, revision=1):
    received = datetime(2026, 12, 6, 14, 30, tzinfo=timezone.utc)
    return [
        ReportRecord(gateway, minute, revision, requests, errors, received)
        for gateway in gateway_ids
        for minute in minutes
    ]


def test_last_complete_minutes_excludes_current_minute():
    now = datetime(2026, 12, 6, 14, 30, 30, tzinfo=timezone.utc)
    minutes = last_complete_minutes(now, 5)
    assert minutes == [
        int(datetime(2026, 12, 6, 14, m, tzinfo=timezone.utc).timestamp())
        for m in range(25, 30)
    ]
    assert all(m % 60 == 0 for m in minutes)
    # The 14:30 minute contains `now` and must not be evaluated.
    current = int(datetime(2026, 12, 6, 14, 30, tzinfo=timezone.utc).timestamp())
    assert current not in minutes


def test_evaluate_passes_when_complete_and_within_ratio():
    now = datetime(2026, 12, 6, 14, 30, 30, tzinfo=timezone.utc)
    minutes = last_complete_minutes(now, 5)
    result = evaluate(
        minutes=minutes,
        max_error_ratio=Decimal("0.05"),
        gateway_ids=("gateway-a", "gateway-b"),
        rows=_rows(minutes, requests=100, errors=4),
    )
    assert result.ok
    assert result.reason == "ok"
    assert result.total_requests == 1000
    assert result.total_errors == 40
    assert result.error_ratio == Decimal("0.04")


def test_aggregate_ratio_uses_both_gateways_not_each():
    now = datetime(2026, 12, 6, 14, 30, 0, tzinfo=timezone.utc)
    minutes = last_complete_minutes(now, 5)
    received = now
    rows = []
    for minute in minutes:
        # gateway-a: 100 requests, 9 errors (9%); gateway-b: 900 requests, 0.
        rows.append(ReportRecord("gateway-a", minute, 1, 100, 9, received))
        rows.append(ReportRecord("gateway-b", minute, 1, 900, 0, received))
    total = Decimal(45) / Decimal(5000)
    result = evaluate(
        minutes=minutes,
        max_error_ratio=Decimal("0.05"),
        gateway_ids=("gateway-a", "gateway-b"),
        rows=rows,
    )
    assert result.ok, "gateway-a's own ratio is 9% but the combined ratio is 0.9%"
    assert result.error_ratio == total


def test_ratio_at_exact_limit_passes_above_fails():
    now = datetime(2026, 12, 6, 14, 30, 0, tzinfo=timezone.utc)
    minutes = last_complete_minutes(now, 5)
    at_limit = evaluate(
        minutes=minutes,
        max_error_ratio=Decimal("0.05"),
        gateway_ids=("gateway-a", "gateway-b"),
        rows=_rows(minutes, requests=100, errors=5),
    )
    assert at_limit.ok, "the rule is 'does not exceed', so equality passes"
    above = evaluate(
        minutes=minutes,
        max_error_ratio=Decimal("0.05"),
        gateway_ids=("gateway-a", "gateway-b"),
        rows=_rows(minutes, requests=100, errors=6),
    )
    assert not above.ok
    assert above.reason == "error_ratio_exceeded"


def test_missing_any_gateway_minute_blocks():
    now = datetime(2026, 12, 6, 14, 30, 0, tzinfo=timezone.utc)
    minutes = last_complete_minutes(now, 5)
    rows = _rows(minutes)
    # Drop one gateway-b report.
    removed = next(r for r in rows if r.gateway_id == "gateway-b")
    rows = [r for r in rows if r is not removed]
    result = evaluate(
        minutes=minutes,
        max_error_ratio=Decimal("0.05"),
        gateway_ids=("gateway-a", "gateway-b"),
        rows=rows,
    )
    assert not result.ok
    assert result.reason == "missing_reports"
    assert list(result.missing_reports) == [
        f"gateway-b@{iso_minute(removed.minute_start)}"
    ]


def test_zero_requests_denied_even_with_all_reports():
    now = datetime(2026, 12, 6, 14, 30, 0, tzinfo=timezone.utc)
    minutes = last_complete_minutes(now, 5)
    result = evaluate(
        minutes=minutes,
        max_error_ratio=Decimal("0.05"),
        gateway_ids=("gateway-a", "gateway-b"),
        rows=_rows(minutes, requests=0, errors=0),
    )
    assert not result.ok
    assert result.reason == "no_requests"
    assert result.error_ratio is None


def test_highest_revision_wins():
    now = datetime(2026, 12, 6, 14, 30, 0, tzinfo=timezone.utc)
    minutes = last_complete_minutes(now, 5)
    received = now
    rows = _rows(minutes, requests=100, errors=0, revision=1)
    # A newer revision reports a burst of errors in one slot; it must win.
    rows.append(
        ReportRecord("gateway-a", minutes[2], 7, 100, 80, received + timedelta(seconds=1))
    )
    result = evaluate(
        minutes=minutes,
        max_error_ratio=Decimal("0.05"),
        gateway_ids=("gateway-a", "gateway-b"),
        rows=rows,
    )
    assert not result.ok, "newer revision with 80% errors must override revision 1"
    selected = {(g.gateway_id, g.minute_start): g for g in result.gateway_minutes}
    slot = selected[("gateway-a", minutes[2])]
    assert slot.revision == 7
    assert slot.error_count == 80


def test_rows_outside_window_are_ignored():
    now = datetime(2026, 12, 6, 14, 30, 0, tzinfo=timezone.utc)
    minutes = last_complete_minutes(now, 5)
    old = minutes[0] - 60
    rows = _rows(minutes) + _rows([old], errors=100)
    result = evaluate(
        minutes=minutes,
        max_error_ratio=Decimal("0.05"),
        gateway_ids=("gateway-a", "gateway-b"),
        rows=rows,
    )
    assert result.ok
    assert len(result.gateway_minutes) == 10
