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


def minute_epoch(value: datetime) -> int:
    """Normalize a datetime to its UTC minute-boundary epoch seconds.

    Naive datetimes are assumed to be UTC. Seconds/microseconds are floored,
    callers that need strict boundary validation check the fields themselves.
    """

    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    value = value.astimezone(timezone.utc)
    return int(value.timestamp()) // 60 * 60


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


# ---------------------------------------------------------------------------
# Version history and range restoration (wrong-revision recovery)
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class VersionRecord:
    """One booked revision in the append-only per-gateway/minute history."""

    id: int
    gateway_id: str
    minute_start: int
    revision: int
    request_count: int
    error_count: int
    received_at: datetime


@dataclass(frozen=True)
class RestorationExclusion:
    """A wrong revision excluded for a closed UTC minute range.

    Every committed restoration is also an exclusion policy: a report whose
    ``(gateway, revision)`` matches and whose minute lies in
    ``[start_minute, end_minute]`` must never be booked again (late arrival or
    retransmission of the wrong version is refused).
    """

    restoration_id: str
    gateway_id: str
    bad_revision: int
    start_minute: int
    end_minute: int


@dataclass(frozen=True)
class ResolvedMinute:
    """Result of restoring one minute: the winning non-excluded version or a gap."""

    minute_start: int
    state: str  # "restored" | "missing"
    revision: int | None = None
    request_count: int | None = None
    error_count: int | None = None
    received_at: datetime | None = None


def exclusion_covers(exclusion: RestorationExclusion, *, gateway_id: str,
                     revision: int, minute_start: int) -> bool:
    return (
        exclusion.gateway_id == gateway_id
        and exclusion.bad_revision == revision
        and exclusion.start_minute <= minute_start <= exclusion.end_minute
    )


def resolve_restoration(
    *,
    minutes: Sequence[int],
    versions: Sequence[VersionRecord],
    exclusions: Sequence[RestorationExclusion],
) -> list[ResolvedMinute]:
    """Resolve a restored minute range.

    For every minute in ``minutes`` (oldest first) the rule is: take the
    highest revision among *booked* versions that are *not excluded* by any
    restoration covering that minute. If no such version exists the minute is
    reported as ``missing`` (缺报). Selection is revision-based and therefore
    independent of the order rows were fetched; ``id`` only breaks ties.
    """

    by_minute: dict[int, list[VersionRecord]] = {}
    for version in versions:
        by_minute.setdefault(version.minute_start, []).append(version)

    resolved: list[ResolvedMinute] = []
    for minute in minutes:
        candidates = [
            version
            for version in by_minute.get(minute, ())
            if not any(
                exclusion_covers(
                    exclusion,
                    gateway_id=version.gateway_id,
                    revision=version.revision,
                    minute_start=minute,
                )
                for exclusion in exclusions
            )
        ]
        if not candidates:
            resolved.append(ResolvedMinute(minute_start=minute, state="missing"))
            continue
        winner = max(candidates, key=lambda version: (version.revision, version.id))
        resolved.append(
            ResolvedMinute(
                minute_start=minute,
                state="restored",
                revision=winner.revision,
                request_count=winner.request_count,
                error_count=winner.error_count,
                received_at=winner.received_at,
            )
        )
    return resolved


def minute_range_epochs(start_minute: int, end_minute: int) -> list[int]:
    """All UTC minute boundaries in the inclusive ``[start, end]`` range."""

    if start_minute > end_minute:
        raise ValueError("start_minute must be <= end_minute")
    return list(range(start_minute, end_minute + 60, 60))
