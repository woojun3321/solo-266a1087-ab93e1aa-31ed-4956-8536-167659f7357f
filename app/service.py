"""Clearance service: fixed window, bounded waiting, atomic grant, credentials."""

from __future__ import annotations

import hashlib
import hmac
import json
import logging
import time
import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from typing import Callable, Sequence

from .config import Settings
from .db import ClearanceData, Database
from .domain import (
    Evaluation,
    ReportRecord,
    RestorationExclusion,
    ResolvedMinute,
    evaluate,
    iso_minute,
    last_complete_minutes,
    minute_epoch,
    minute_range_epochs,
    minute_start,
    resolve_restoration,
    utc_now,
)

logger = logging.getLogger(__name__)


class UnknownGateway(ValueError):
    pass


class InvalidReport(ValueError):
    pass


@dataclass(frozen=True)
class IngestResult:
    """Outcome of one report ingestion.

    Tuple-compatible with the previous ``(accepted, stored_revision)``
    contract so existing callers keep working; ``reason`` explains why a
    report was or wasn't booked.
    """

    accepted: bool
    stored_revision: int
    reason: str = "booked"

    def __iter__(self):
        yield self.accepted
        yield self.stored_revision


@dataclass(frozen=True)
class RestoreOutcome:
    """Result of an atomic whole-range restoration."""

    restoration_id: str
    gateway_id: str
    start_minute: int
    end_minute: int
    bad_revision: int
    applied_at: str
    items: tuple[ResolvedMinute, ...]

    @property
    def minutes_total(self) -> int:
        return len(self.items)

    @property
    def restored_count(self) -> int:
        return sum(1 for item in self.items if item.state == "restored")

    @property
    def missing_count(self) -> int:
        return sum(1 for item in self.items if item.state == "missing")

    @property
    def missing_minutes(self) -> list[str]:
        return [iso_minute(item.minute_start) for item in self.items if item.state == "missing"]


@dataclass(frozen=True)
class ReportMinuteView:
    minute_start: int
    reported: bool
    revision: int | None
    request_count: int | None
    error_count: int | None
    received_at: str | None


@dataclass(frozen=True)
class ReportRangeView:
    gateway_id: str
    minutes: tuple[int, ...]
    items: tuple[ReportMinuteView, ...]


@dataclass(frozen=True)
class VersionHistoryItem:
    booking_order: int
    minute_start: int
    revision: int
    request_count: int
    error_count: int
    received_at: str
    excluded: bool
    exclusion_id: str | None


@dataclass(frozen=True)
class ClearanceOutcome:
    release_id: str
    granted: bool
    clearance: dict | None
    evaluation: Evaluation
    outcome: str  # "granted" | "existing" | "denied" | "deferred" | "timeout"
    http_status: int
    detail: str
    max_error_ratio: Decimal


class ClearanceService:
    def __init__(
        self,
        settings: Settings,
        database: Database,
        *,
        clock: Callable[[], datetime] = utc_now,
        monotonic: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        self.settings = settings
        self.db = database
        self.clock = clock
        self.monotonic = monotonic
        self.sleep = sleep
        self._signing_key = self.db.ensure_signing_key()

    # -- reports ---------------------------------------------------------
    def ingest(
        self,
        *,
        gateway_id: str,
        minute: datetime,
        revision: int,
        requests: int,
        errors: int,
        received_at: datetime | None = None,
    ) -> IngestResult:
        if gateway_id not in self.settings.gateway_ids:
            raise UnknownGateway(
                f"unknown gateway {gateway_id!r}; expected one of "
                f"{list(self.settings.gateway_ids)}"
            )
        if errors > requests:
            raise InvalidReport("errors (5xx count) cannot exceed requests")
        if minute.tzinfo is None:
            minute = minute.replace(tzinfo=timezone.utc)
        minute = minute.astimezone(timezone.utc)
        if minute.second or minute.microsecond:
            raise InvalidReport(
                "minute must be an exact UTC minute boundary (seconds must be 00)"
            )
        if minute.timestamp() > self.clock().timestamp():
            raise InvalidReport("minute must not be in the future")

        accepted, stored_revision, reason = self.db.record_report(
            gateway_id=gateway_id,
            minute_start=int(minute.timestamp()),
            revision=revision,
            request_count=requests,
            error_count=errors,
            received_at=received_at or self.clock(),
        )
        if accepted:
            self._prune()
        elif reason == "excluded_wrong_revision":
            logger.info(
                "refused excluded wrong revision gateway=%s minute=%s revision=%s",
                gateway_id,
                iso_minute(int(minute.timestamp()) // 60 * 60),
                revision,
            )
        return IngestResult(accepted=accepted, stored_revision=stored_revision, reason=reason)

    def _prune(self) -> None:
        keep_from = int(
            (self.clock() - timedelta(hours=self.settings.report_retention_hours)).timestamp()
        )
        self.db.prune_reports(keep_from)

    # -- restoration -----------------------------------------------------
    def _validate_restore_window(
        self, gateway_id: str, start: datetime, end: datetime
    ) -> tuple[int, int]:
        if gateway_id not in self.settings.gateway_ids:
            raise UnknownGateway(
                f"unknown gateway {gateway_id!r}; expected one of "
                f"{list(self.settings.gateway_ids)}"
            )
        start_utc = start.astimezone(timezone.utc) if start.tzinfo else start.replace(
            tzinfo=timezone.utc
        )
        end_utc = end.astimezone(timezone.utc) if end.tzinfo else end.replace(
            tzinfo=timezone.utc
        )
        if start_utc.second or start_utc.microsecond or end_utc.second or end_utc.microsecond:
            raise InvalidReport(
                "start_minute and end_minute must be exact UTC minute boundaries "
                "(seconds must be 00)"
            )
        start_epoch = int(start_utc.timestamp()) // 60 * 60
        end_epoch = int(end_utc.timestamp()) // 60 * 60
        if start_epoch > end_epoch:
            raise InvalidReport("start_minute must be at or before end_minute (inclusive range)")
        now = self.clock()
        if end_epoch > minute_start(now):
            raise InvalidReport("end_minute must not be in a future minute")
        cutoff = int(
            (now - timedelta(hours=self.settings.report_retention_hours)).timestamp()
        )
        if start_epoch < cutoff:
            raise InvalidReport(
                f"start_minute {iso_minute(start_epoch)} is outside the "
                f"{self.settings.report_retention_hours:g}-hour retention window "
                f"(reports older than {iso_minute(cutoff // 60 * 60)} are pruned)"
            )
        return start_epoch, end_epoch

    def restore_reports(
        self,
        *,
        gateway_id: str,
        start_minute: datetime,
        end_minute: datetime,
        bad_revision: int,
    ) -> RestoreOutcome:
        """Restore one gateway's report segment by excluding a wrong revision.

        The whole inclusive range is resolved and materialised inside a single
        ``BEGIN IMMEDIATE`` transaction together with the restoration record
        and its exclusion policy. Readers therefore observe either the entire
        pre-restore segment or the entire post-restore segment; any failure
        rolls the transaction back and leaves the previous reports in place.
        """

        start_epoch, end_epoch = self._validate_restore_window(
            gateway_id, start_minute, end_minute
        )
        minutes = minute_range_epochs(start_epoch, end_epoch)
        restoration_id = f"rst_{uuid.uuid4().hex[:16]}"
        applied_at = self.clock().astimezone(timezone.utc).isoformat(timespec="microseconds")

        with self.db.transaction() as connection:
            # Prior exclusions stay in force; the new wrong revision is added
            # to the policy for this exact inclusive range.
            exclusions = self.db.fetch_exclusions(gateway_id, connection)
            exclusions.append(
                RestorationExclusion(
                    restoration_id=restoration_id,
                    gateway_id=gateway_id,
                    bad_revision=bad_revision,
                    start_minute=start_epoch,
                    end_minute=end_epoch,
                )
            )
            versions = self.db.fetch_versions(
                gateway_id,
                start_minute=start_epoch,
                end_minute=end_epoch,
                connection=connection,
            )
            resolved = resolve_restoration(
                minutes=minutes, versions=versions, exclusions=exclusions
            )

            for item in resolved:
                if item.state == "restored":
                    assert item.revision is not None and item.received_at is not None
                    self.db.materialize_report(
                        connection,
                        gateway_id=gateway_id,
                        minute_start=item.minute_start,
                        revision=item.revision,
                        request_count=item.request_count or 0,
                        error_count=item.error_count or 0,
                        received_at=item.received_at,
                    )
                else:
                    # No booked, non-excluded version: the slot becomes 缺报.
                    self.db.remove_report(
                        connection, gateway_id=gateway_id, minute_start=item.minute_start
                    )

            restored_count = sum(1 for item in resolved if item.state == "restored")
            missing_count = len(resolved) - restored_count
            result_payload = [
                {
                    "minute": iso_minute(item.minute_start),
                    "minute_start": item.minute_start,
                    "state": item.state,
                    "revision": item.revision,
                    "requests": item.request_count,
                    "errors5xx": item.error_count,
                }
                for item in resolved
            ]
            self.db.insert_restoration(
                connection,
                restoration_id=restoration_id,
                gateway_id=gateway_id,
                start_minute=start_epoch,
                end_minute=end_epoch,
                bad_revision=bad_revision,
                status="applied",
                created_at=applied_at,
                applied_at=applied_at,
                minutes_total=len(resolved),
                minutes_restored=restored_count,
                minutes_missing=missing_count,
                result_json=json.dumps(result_payload, sort_keys=True),
            )

        logger.info(
            "restored reports gateway=%s range=%s..%s bad_revision=%s "
            "restored=%s missing=%s id=%s",
            gateway_id,
            iso_minute(start_epoch),
            iso_minute(end_epoch),
            bad_revision,
            restored_count,
            missing_count,
            restoration_id,
        )
        return RestoreOutcome(
            restoration_id=restoration_id,
            gateway_id=gateway_id,
            start_minute=start_epoch,
            end_minute=end_epoch,
            bad_revision=bad_revision,
            applied_at=applied_at,
            items=tuple(resolved),
        )

    def report_range_view(
        self, *, gateway_id: str, start_minute: datetime, end_minute: datetime
    ) -> ReportRangeView:
        """Effective (materialised) reports for an inclusive UTC minute range."""

        if gateway_id not in self.settings.gateway_ids:
            raise UnknownGateway(
                f"unknown gateway {gateway_id!r}; expected one of "
                f"{list(self.settings.gateway_ids)}"
            )
        start_epoch = minute_epoch(start_minute)
        end_epoch = minute_epoch(end_minute)
        if start_epoch > end_epoch:
            raise InvalidReport("start_minute must be at or before end_minute")
        minutes = minute_range_epochs(start_epoch, end_epoch)
        rows = self.db.fetch_reports(minutes, [gateway_id])
        by_minute = {row.minute_start: row for row in rows}
        items = tuple(
            ReportMinuteView(
                minute_start=minute,
                reported=minute in by_minute,
                revision=by_minute[minute].revision if minute in by_minute else None,
                request_count=(
                    by_minute[minute].request_count if minute in by_minute else None
                ),
                error_count=(
                    by_minute[minute].error_count if minute in by_minute else None
                ),
                received_at=(
                    by_minute[minute].received_at.isoformat(timespec="microseconds")
                    if minute in by_minute
                    else None
                ),
            )
            for minute in minutes
        )
        return ReportRangeView(gateway_id=gateway_id, minutes=tuple(minutes), items=items)

    def version_history(
        self, *, gateway_id: str, minute: datetime
    ) -> tuple[VersionHistoryItem, ...]:
        """All booked versions for one minute with their exclusion state."""

        if gateway_id not in self.settings.gateway_ids:
            raise UnknownGateway(
                f"unknown gateway {gateway_id!r}; expected one of "
                f"{list(self.settings.gateway_ids)}"
            )
        epoch = minute_epoch(minute)
        versions = self.db.fetch_versions(gateway_id, minute_start=epoch)
        exclusions = self.db.fetch_exclusions(gateway_id)
        items = []
        for version in versions:
            matching = next(
                (
                    exclusion
                    for exclusion in exclusions
                    if exclusion.bad_revision == version.revision
                    and exclusion.start_minute <= epoch <= exclusion.end_minute
                ),
                None,
            )
            items.append(
                VersionHistoryItem(
                    booking_order=version.id,
                    minute_start=epoch,
                    revision=version.revision,
                    request_count=version.request_count,
                    error_count=version.error_count,
                    received_at=version.received_at.isoformat(timespec="microseconds"),
                    excluded=matching is not None,
                    exclusion_id=matching.restoration_id if matching else None,
                )
            )
        return tuple(items)

    def list_restorations(self) -> list[dict]:
        return self.db.list_restorations()

    def get_restoration(self, restoration_id: str) -> dict | None:
        return self.db.get_restoration(restoration_id)

    # -- evaluation ------------------------------------------------------
    def evaluate_minutes(self, minutes: Sequence[int], connection=None) -> Evaluation:
        rows: list[ReportRecord] = self.db.fetch_reports(
            minutes, self.settings.gateway_ids, connection=connection
        )
        return evaluate(
            minutes=minutes,
            max_error_ratio=self.settings.max_error_ratio,
            gateway_ids=self.settings.gateway_ids,
            rows=rows,
        )

    def _sign(self, release_id: str, issued_at: str) -> str:
        payload = f"{release_id}|{issued_at}".encode()
        digest = hmac.new(self._signing_key.encode(), payload, hashlib.sha256).hexdigest()
        return f"rc1_{digest}"

    def _existing(self, release_id: str) -> ClearanceOutcome | None:
        """Return the stored decision for a release, if any."""

        stored = self.db.get_clearance(release_id)
        if stored is None:
            return None
        minutes = list(range(stored["window_start"], stored["window_end"] + 1, 60))
        return ClearanceOutcome(
            release_id=release_id,
            granted=True,
            clearance=stored,
            evaluation=self.evaluate_minutes(minutes),
            outcome="existing",
            http_status=200,
            detail=(
                "clearance already issued for this release; "
                "returning the original credential and revisions"
            ),
            max_error_ratio=self.settings.max_error_ratio,
        )

    def _not_granted(
        self,
        release_id: str,
        minutes: Sequence[int],
        evaluation: Evaluation,
        *,
        outcome: str,
        detail: str,
    ) -> ClearanceOutcome:
        """Build a refusal, but prefer an already-issued clearance if one appeared."""

        raced = self._existing(release_id)
        if raced is not None:
            return raced
        return ClearanceOutcome(
            release_id=release_id,
            granted=False,
            clearance=None,
            evaluation=evaluation,
            outcome=outcome,
            http_status=409,
            detail=detail,
            max_error_ratio=self.settings.max_error_ratio,
        )

    # -- clearance -------------------------------------------------------
    def request_clearance(
        self,
        *,
        release_id: str,
        wait_seconds: float = 0.0,
    ) -> ClearanceOutcome:
        existing = self._existing(release_id)
        if existing is not None:
            return existing

        capped_wait = min(max(wait_seconds, 0.0), self.settings.max_wait_seconds)
        # The window is fixed at arrival. Late reports fill these slots; waiting
        # cannot slide the window past minutes that never arrive.
        minutes = last_complete_minutes(self.clock(), self.settings.window_minutes)

        if capped_wait == 0:
            evaluation = self.evaluate_minutes(minutes)
            if evaluation.ok:
                return self._decision(release_id, minutes, evaluation)
            if evaluation.reason == "missing_reports":
                return self._not_granted(
                    release_id,
                    minutes,
                    evaluation,
                    outcome="deferred",
                    detail=(
                        "reports are missing; request again with wait_seconds to "
                        "wait for late reports"
                    ),
                )
            return self._not_granted(
                release_id,
                minutes,
                evaluation,
                outcome="denied",
                detail=evaluation.detail,
            )

        deadline = self.monotonic() + capped_wait
        while True:
            evaluation = self.evaluate_minutes(minutes)
            if evaluation.ok:
                granted = self._grant(release_id, minutes)
                if granted is not None:
                    return granted
                # A newer revision landed between check and grant; re-poll.
                continue

            if evaluation.reason != "missing_reports":
                return self._not_granted(
                    release_id,
                    minutes,
                    evaluation,
                    outcome="denied",
                    detail=evaluation.detail,
                )

            if self.monotonic() >= deadline:
                return self._not_granted(
                    release_id,
                    minutes,
                    evaluation,
                    outcome="timeout",
                    detail=(
                        "reports are still missing and the wait budget "
                        f"({capped_wait:.1f}s) was exhausted; retry later"
                    ),
                )
            self.sleep(min(deadline - self.monotonic(), self.settings.poll_interval_seconds))

    def _decision(
        self, release_id: str, minutes: Sequence[int], evaluation: Evaluation
    ) -> ClearanceOutcome:
        granted = self._grant(release_id, minutes)
        if granted is not None:
            return granted
        # Lost a race to a newer revision; re-evaluate this window.
        evaluation = self.evaluate_minutes(minutes)
        return self._not_granted(
            release_id,
            minutes,
            evaluation,
            outcome="denied",
            detail=evaluation.detail,
        )

    def _grant(self, release_id: str, minutes: Sequence[int]) -> ClearanceOutcome | None:
        """Evaluate and persist inside one write transaction.

        Returns ``None`` when the transaction-time evaluation no longer passes.
        Holding the write lock ensures the revisions signed into the credential
        are exactly the highest booked revisions at signing time.
        """

        with self.db.transaction() as connection:
            concurrent = self.db.get_clearance(release_id, connection)
            if concurrent is not None:
                return ClearanceOutcome(
                    release_id=release_id,
                    granted=True,
                    clearance=concurrent,
                    evaluation=self.evaluate_minutes(minutes, connection),
                    outcome="existing",
                    http_status=200,
                    detail="a concurrent request issued this clearance first; returning it",
                    max_error_ratio=self.settings.max_error_ratio,
                )

            evaluation = self.evaluate_minutes(minutes, connection)
            if not evaluation.ok:
                return None

            issued_at = (
                self.clock().astimezone(timezone.utc).isoformat(timespec="microseconds")
            )
            revisions: dict[str, dict[str, int]] = {
                gateway: {} for gateway in self.settings.gateway_ids
            }
            for gm in evaluation.gateway_minutes:
                revisions[gm.gateway_id][iso_minute(gm.minute_start)] = gm.revision
            data = ClearanceData(
                release_id=release_id,
                credential=self._sign(release_id, issued_at),
                issued_at=issued_at,
                window_start=minutes[0],
                window_end=minutes[-1],
                window_minutes=len(minutes),
                total_requests=evaluation.total_requests,
                total_errors=evaluation.total_errors,
                error_ratio=str(evaluation.error_ratio),
                max_error_ratio=str(self.settings.max_error_ratio),
                gateway_ids=tuple(self.settings.gateway_ids),
                revisions=revisions,
            )
            self.db.insert_clearance(data, connection)
            return ClearanceOutcome(
                release_id=release_id,
                granted=True,
                clearance=self.db.clearance_from_data(data),
                evaluation=evaluation,
                outcome="granted",
                http_status=201,
                detail="all reports complete, requests observed and 5xx ratio within limit",
                max_error_ratio=self.settings.max_error_ratio,
            )

    # -- lookups ---------------------------------------------------------
    def lookup(self, release_id: str) -> ClearanceOutcome | None:
        stored = self.db.get_clearance(release_id)
        if stored is None:
            return None
        minutes = list(range(stored["window_start"], stored["window_end"] + 1, 60))
        return ClearanceOutcome(
            release_id=release_id,
            granted=True,
            clearance=stored,
            evaluation=self.evaluate_minutes(minutes),
            outcome="existing",
            http_status=200,
            detail="previously issued clearance loaded from storage",
            max_error_ratio=self.settings.max_error_ratio,
        )

    def get_clearance(self, release_id: str) -> dict | None:
        return self.db.get_clearance(release_id)

    def verify_credential(self, release_id: str, credential: str) -> bool:
        stored = self.db.get_clearance(release_id)
        if stored is None:
            return False
        expected = self._sign(release_id, stored["issued_at"])
        return hmac.compare_digest(expected, credential)
