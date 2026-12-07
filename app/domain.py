"""Domain model: minute buckets, reports and the clearance evaluation.

Terminology
-----------
* ``minute_start`` -- a UTC minute boundary stored as integer epoch seconds.
* revision -- monotonic per-gateway sequence number supplied by the reporter.
  Only a strictly newer revision replaces what is stored for that
  (gateway, minute), so retries are idempotent and the highest revision wins.
* evaluation window -- the ``window_minutes`` most recent *complete* minutes
  ending just before the moment a clearance request arrives. It is fixed at
  arrival time; waiting for late reports fills those same slots.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone
from decimal import Decimal
from typing import Sequence


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def minute_start(now: datetime) -> int:
    """Epoch seconds of the UTC minute containing ``now``."""

    return int(now.timestamp()) // 60 * 60


def iso_minute(epoch: int) -> str:
    return datetime.fromtimestamp(epoch, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def last_complete_minutes(now: datetime, window_minutes: int) -> list[int]:
    """Return the ``window_minutes`` most recent whole minutes before ``now``.

    Oldest first. The minute containing ``now`` is excluded because it has not
    completed yet.
    """

    current = minute_start(now)
    return [current - 60 * offset for offset in range(window_minutes, 0, -1)]


@dataclass(frozen=True)
class ReportRecord:
    gateway_id: str
    minute_start: int
    revision: int
    request_count: int
    error_count: int
    received_at: datetime


@dataclass(frozen=True)
class GatewayMinute:
    """Resolved (highest-revision) state for one gateway in one minute."""

    gateway_id: str
    minute_start: int
    revision: int
    request_count: int
    error_count: int


@dataclass(frozen=True)
class Evaluation:
    ok: bool
    reason: str
    detail: str
    minutes: tuple[int, ...]
    missing_reports: tuple[str, ...] = ()
    missing_by_gateway: dict[str, list[int]] = field(default_factory=dict)
    total_requests: int = 0
    total_errors: int = 0
    error_ratio: Decimal | None = None
    gateway_minutes: tuple[GatewayMinute, ...] = ()


def evaluate(
    *,
    minutes: Sequence[int],
    max_error_ratio: Decimal,
    gateway_ids: Sequence[str],
    rows: Sequence[ReportRecord],
) -> Evaluation:
    """Apply the release rule to reports stored for a fixed window.

    All (gateway, minute) pairs must be present, the aggregate request count
    must be positive, and the combined 5xx ratio across both gateways must not
    exceed ``max_error_ratio``.
    """

    minutes = tuple(minutes)
    minute_set = set(minutes)

    chosen: dict[tuple[str, int], ReportRecord] = {}
    for row in rows:
        if row.minute_start not in minute_set or row.gateway_id not in gateway_ids:
            continue
        key = (row.gateway_id, row.minute_start)
        existing = chosen.get(key)
        if existing is None or (row.revision, row.received_at) > (
            existing.revision,
            existing.received_at,
        ):
            chosen[key] = row

    selected = tuple(
        GatewayMinute(
            gateway_id=row.gateway_id,
            minute_start=row.minute_start,
            revision=row.revision,
            request_count=row.request_count,
            error_count=row.error_count,
        )
        for row in sorted(chosen.values(), key=lambda r: (r.minute_start, r.gateway_id))
    )

    missing: list[str] = []
    missing_by_gateway: dict[str, list[int]] = {gateway: [] for gateway in gateway_ids}
    for gateway in gateway_ids:
        for minute in minutes:
            if (gateway, minute) not in chosen:
                missing.append(f"{gateway}@{iso_minute(minute)}")
                missing_by_gateway[gateway].append(minute)

    total_requests = sum(gm.request_count for gm in selected)
    total_errors = sum(gm.error_count for gm in selected)
    ratio = Decimal(total_errors) / Decimal(total_requests) if total_requests else None

    if missing:
        return Evaluation(
            ok=False,
            reason="missing_reports",
            detail=(
                f"{len(missing)} gateway/minute report(s) missing for the "
                f"{len(minutes)}-minute window ending {iso_minute(minutes[-1])}"
            ),
            minutes=minutes,
            missing_reports=tuple(missing),
            missing_by_gateway=missing_by_gateway,
            total_requests=total_requests,
            total_errors=total_errors,
            error_ratio=ratio,
            gateway_minutes=selected,
        )

    if total_requests == 0:
        return Evaluation(
            ok=False,
            reason="no_requests",
            detail="all reports for the window contain zero requests",
            minutes=minutes,
            total_requests=0,
            total_errors=0,
            error_ratio=None,
            gateway_minutes=selected,
        )

    assert ratio is not None
    if ratio > max_error_ratio:
        return Evaluation(
            ok=False,
            reason="error_ratio_exceeded",
            detail=f"combined 5xx ratio {ratio:.4f} exceeds limit {max_error_ratio}",
            minutes=minutes,
            total_requests=total_requests,
            total_errors=total_errors,
            error_ratio=ratio,
            gateway_minutes=selected,
        )

    return Evaluation(
        ok=True,
        reason="ok",
        detail=(
            f"{total_errors}/{total_requests} 5xx across both gateways "
            f"({ratio:.4f}) is within limit {max_error_ratio}"
        ),
        minutes=minutes,
        total_requests=total_requests,
        total_errors=total_errors,
        error_ratio=ratio,
        gateway_minutes=selected,
    )
