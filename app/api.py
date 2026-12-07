"""HTTP API for the release clearance service.

Endpoints
---------
POST /api/v1/reports                     ingest a per-gateway minute report
GET  /api/v1/reports                     effective reports over a UTC minute range
GET  /api/v1/reports/versions            every booked version of one minute
POST /api/v1/reports/restore             restore a range by excluding a wrong revision
POST /api/v1/restore                     alias for /api/v1/reports/restore
GET  /api/v1/restorations                list committed range restorations
GET  /api/v1/restorations/{id}          fetch one restoration with per-minute result
POST /api/v1/clearances                  apply for a release clearance
GET  /api/v1/clearances/{release_id}     fetch a decision (survives restarts)
POST /api/v1/credentials/verify          verify a credential
GET  /healthz                            liveness/readiness
"""

from __future__ import annotations

import re
from datetime import datetime
from typing import Annotated, Literal

from fastapi import APIRouter, Depends, HTTPException, Path, Query, Request, Response, status
from pydantic import BaseModel, ConfigDict, Field, field_validator

from .domain import iso_minute
from .service import (
    ClearanceOutcome,
    ClearanceService,
    InvalidReport,
    UnknownGateway,
)

_RELEASE_PATTERN = r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$"
ReleaseId = Annotated[str, Path(pattern=_RELEASE_PATTERN)]

router = APIRouter(prefix="/api/v1")


# -- schemas --------------------------------------------------------------
class ReportIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    gateway_id: str = Field(min_length=1, max_length=64)
    minute: datetime = Field(description="UTC minute boundary, e.g. 2026-12-06T14:05:00Z")
    revision: int = Field(
        ge=1,
        description="Monotonic per-gateway revision; the highest revision per minute wins",
    )
    requests: int = Field(ge=0, description="Requests observed in that minute")
    errors: int = Field(
        ge=0, alias="errors5xx", description="5xx responses observed in that minute"
    )

    @field_validator("minute")
    @classmethod
    def _minute_has_tz(cls, value: datetime) -> datetime:
        if value.tzinfo is None:
            raise ValueError("minute must include a timezone (prefer UTC, e.g. ...Z)")
        return value


class ReportAccepted(BaseModel):
    accepted: bool
    gateway_id: str
    minute: str
    stored_revision: int
    reason: str = Field(
        default="booked",
        description=(
            "booked | duplicate_version | stale_revision | "
            "excluded_wrong_revision"
        ),
    )


class RestoreIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    gateway_id: str = Field(min_length=1, max_length=64, description="Gateway to restore")
    start_minute: datetime = Field(
        description="Inclusive UTC start minute boundary, e.g. 2026-12-07T00:00:00Z"
    )
    end_minute: datetime = Field(
        description="Inclusive UTC end minute boundary, within the retention window"
    )
    bad_revision: int = Field(
        ge=1,
        description="Revision number of the wrong (post-upgrade) version to exclude",
    )

    @field_validator("start_minute", "end_minute")
    @classmethod
    def _minute_has_tz(cls, value: datetime) -> datetime:
        if value.tzinfo is None:
            raise ValueError("minute must include a timezone (prefer UTC, e.g. ...Z)")
        return value


class RestoredMinuteOut(BaseModel):
    minute: str
    state: Literal["restored", "missing"]
    revision: int | None = None
    requests: int | None = None
    errors5xx: int | None = None


class RestoreOut(BaseModel):
    restoration_id: str
    status: str
    gateway_id: str
    start: str
    end: str
    minutes: int
    bad_revision: int
    restored_count: int
    missing_count: int
    missing_minutes: list[str]
    applied_at: str
    items: list[RestoredMinuteOut]


class ReportMinuteOut(BaseModel):
    minute: str
    status: Literal["reported", "missing"]
    revision: int | None = None
    requests: int | None = None
    errors5xx: int | None = None
    received_at: str | None = None


class ReportRangeOut(BaseModel):
    gateway_id: str
    start: str
    end: str
    minutes: int
    reported_count: int
    missing_count: int
    missing_minutes: list[str]
    items: list[ReportMinuteOut]


class VersionOut(BaseModel):
    booking_order: int
    minute: str
    revision: int
    requests: int
    errors5xx: int
    received_at: str
    excluded: bool
    exclusion_id: str | None = None


class VersionHistoryOut(BaseModel):
    gateway_id: str
    minute: str
    versions: list[VersionOut]


class RestorationSummaryOut(BaseModel):
    restoration_id: str
    gateway_id: str
    start: str
    end: str
    bad_revision: int
    status: str
    applied_at: str
    minutes_total: int
    minutes_restored: int
    minutes_missing: int


class RestorationDetailOut(RestorationSummaryOut):
    result: list[dict]


class ClearanceIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    release_id: str = Field(min_length=1, max_length=128)
    wait_seconds: float = Field(
        default=0.0,
        ge=0.0,
        description="Wait budget for missing reports; capped server-side",
    )

    @field_validator("release_id")
    @classmethod
    def _release_pattern(cls, value: str) -> str:
        if not re.fullmatch(_RELEASE_PATTERN, value):
            raise ValueError("release_id contains unsupported characters")
        return value


class WindowOut(BaseModel):
    start: str
    end: str
    minutes: int


class GatewayRevisions(BaseModel):
    gateway_id: str
    revisions: dict[str, int]


class ClearanceOut(BaseModel):
    granted: bool
    outcome: str
    release_id: str
    credential: str | None = None
    issued_at: str | None = None
    window: WindowOut
    total_requests: int
    total_errors: int
    error_ratio: str | None
    max_error_ratio: str
    gateways: list[GatewayRevisions]
    missing_reports: list[str] = Field(default_factory=list)
    reason: str
    detail: str
    replayed: bool = False


class VerifyIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    release_id: str = Field(min_length=1, max_length=128)
    credential: str = Field(min_length=1, max_length=256)


class VerifyOut(BaseModel):
    release_id: str
    valid: bool


class HealthOut(BaseModel):
    status: str


# -- dependencies ---------------------------------------------------------
def _service(request: Request) -> ClearanceService:
    return request.app.state.service


ServiceDep = Annotated[ClearanceService, Depends(_service)]


def _http_error(code: int, error: str, detail: str) -> HTTPException:
    return HTTPException(status_code=code, detail={"error": error, "detail": detail})


# -- serialisation --------------------------------------------------------
def _resolve_gateways(outcome: ClearanceOutcome) -> list[GatewayRevisions]:
    clearance = outcome.clearance
    if clearance is not None:
        return [
            GatewayRevisions(gateway_id=gateway, revisions=dict(values))
            for gateway, values in clearance["revisions"].items()
        ]
    observed: dict[str, dict[str, int]] = {}
    for gm in outcome.evaluation.gateway_minutes:
        observed.setdefault(gm.gateway_id, {})[iso_minute(gm.minute_start)] = gm.revision
    missing_by_gateway: dict[str, dict[str, int]] = {}
    for gateway, missing in outcome.evaluation.missing_by_gateway.items():
        for minute in missing:
            missing_by_gateway.setdefault(gateway, {})[iso_minute(minute)] = 0
    result = []
    for gateway in outcome.evaluation.missing_by_gateway.keys() | observed.keys():
        merged = dict(missing_by_gateway.get(gateway, {}))
        merged.update(observed.get(gateway, {}))
        result.append(GatewayRevisions(gateway_id=gateway, revisions=merged))
    return sorted(result, key=lambda g: g.gateway_id)


def _clearance_response(outcome: ClearanceOutcome) -> ClearanceOut:
    clearance = outcome.clearance
    evaluation = outcome.evaluation
    stored = clearance is not None
    window_start = clearance["window_start"] if stored else evaluation.minutes[0]
    window_end = clearance["window_end"] if stored else evaluation.minutes[-1]
    window_minutes = clearance["window_minutes"] if stored else len(evaluation.minutes)
    return ClearanceOut(
        granted=outcome.granted,
        outcome=outcome.outcome,
        release_id=clearance["release_id"] if stored else outcome.release_id,
        credential=clearance["credential"] if stored else None,
        issued_at=clearance["issued_at"] if stored else None,
        window=WindowOut(
            start=iso_minute(window_start),
            end=iso_minute(window_end),
            minutes=window_minutes,
        ),
        total_requests=(
            clearance["total_requests"] if stored else evaluation.total_requests
        ),
        total_errors=clearance["total_errors"] if stored else evaluation.total_errors,
        error_ratio=(
            clearance["error_ratio"]
            if stored
            else (str(evaluation.error_ratio) if evaluation.error_ratio is not None else None)
        ),
        max_error_ratio=str(outcome.max_error_ratio),
        gateways=_resolve_gateways(outcome),
        # A stored clearance was granted, so its original decision stands even
        # if reports have since aged out of retention.
        missing_reports=[] if stored else list(evaluation.missing_reports),
        reason="ok" if stored else evaluation.reason,
        detail=outcome.detail,
        replayed=outcome.outcome == "existing",
    )


# -- endpoints ------------------------------------------------------------
@router.post(
    "/reports",
    response_model=ReportAccepted,
    status_code=status.HTTP_202_ACCEPTED,
    summary="Submit a gateway minute report",
)
def submit_report(payload: ReportIn, service: ServiceDep) -> ReportAccepted:
    try:
        result = service.ingest(
            gateway_id=payload.gateway_id,
            minute=payload.minute,
            revision=payload.revision,
            requests=payload.requests,
            errors=payload.errors,
        )
    except UnknownGateway as exc:
        raise _http_error(status.HTTP_404_NOT_FOUND, "unknown_gateway", str(exc)) from exc
    except InvalidReport as exc:
        raise _http_error(
            status.HTTP_422_UNPROCESSABLE_ENTITY, "invalid_report", str(exc)
        ) from exc
    return ReportAccepted(
        accepted=result.accepted,
        gateway_id=payload.gateway_id,
        minute=iso_minute(int(payload.minute.timestamp()) // 60 * 60),
        stored_revision=result.stored_revision,
        reason=result.reason,
    )


@router.get(
    "/reports",
    response_model=ReportRangeOut,
    summary="Read the effective report for a gateway over an inclusive UTC minute range",
)
def read_reports(
    service: ServiceDep,
    gateway_id: str = Query(min_length=1, max_length=64),
    start_minute: datetime = Query(
        description="Inclusive UTC start minute boundary, e.g. 2026-12-07T00:00:00Z"
    ),
    end_minute: datetime = Query(
        description="Inclusive UTC end minute boundary, e.g. 2026-12-07T01:00:00Z"
    ),
) -> ReportRangeOut:
    try:
        view = service.report_range_view(
            gateway_id=gateway_id, start_minute=start_minute, end_minute=end_minute
        )
    except UnknownGateway as exc:
        raise _http_error(status.HTTP_404_NOT_FOUND, "unknown_gateway", str(exc)) from exc
    except InvalidReport as exc:
        raise _http_error(
            status.HTTP_422_UNPROCESSABLE_ENTITY, "invalid_range", str(exc)
        ) from exc
    items = [
        ReportMinuteOut(
            minute=iso_minute(item.minute_start),
            status="reported" if item.reported else "missing",
            revision=item.revision,
            requests=item.request_count,
            errors5xx=item.error_count,
            received_at=item.received_at,
        )
        for item in view.items
    ]
    missing = [item.minute for item in items if item.status == "missing"]
    return ReportRangeOut(
        gateway_id=view.gateway_id,
        start=iso_minute(view.minutes[0]),
        end=iso_minute(view.minutes[-1]),
        minutes=len(view.minutes),
        reported_count=len(items) - len(missing),
        missing_count=len(missing),
        missing_minutes=missing,
        items=items,
    )


@router.get(
    "/reports/versions",
    response_model=VersionHistoryOut,
    summary="List every booked version of one gateway/minute (original basis)",
)
def read_report_versions(
    service: ServiceDep,
    gateway_id: str = Query(min_length=1, max_length=64),
    minute: datetime = Query(description="UTC minute boundary, e.g. 2026-12-07T00:00:00Z"),
) -> VersionHistoryOut:
    try:
        versions = service.version_history(gateway_id=gateway_id, minute=minute)
    except UnknownGateway as exc:
        raise _http_error(status.HTTP_404_NOT_FOUND, "unknown_gateway", str(exc)) from exc
    except InvalidReport as exc:
        raise _http_error(
            status.HTTP_422_UNPROCESSABLE_ENTITY, "invalid_minute", str(exc)
        ) from exc
    return VersionHistoryOut(
        gateway_id=gateway_id,
        minute=iso_minute(int(minute.timestamp()) // 60 * 60),
        versions=[
            VersionOut(
                booking_order=item.booking_order,
                minute=iso_minute(item.minute_start),
                revision=item.revision,
                requests=item.request_count,
                errors5xx=item.error_count,
                received_at=item.received_at,
                excluded=item.excluded,
                exclusion_id=item.exclusion_id,
            )
            for item in versions
        ],
    )


def _restore_response(outcome) -> RestoreOut:
    return RestoreOut(
        restoration_id=outcome.restoration_id,
        status="applied",
        gateway_id=outcome.gateway_id,
        start=iso_minute(outcome.start_minute),
        end=iso_minute(outcome.end_minute),
        minutes=outcome.minutes_total,
        bad_revision=outcome.bad_revision,
        restored_count=outcome.restored_count,
        missing_count=outcome.missing_count,
        missing_minutes=outcome.missing_minutes,
        applied_at=outcome.applied_at,
        items=[
            RestoredMinuteOut(
                minute=iso_minute(item.minute_start),
                state=item.state,
                revision=item.revision,
                requests=item.request_count,
                errors5xx=item.error_count,
            )
            for item in outcome.items
        ],
    )


@router.post(
    "/reports/restore",
    response_model=RestoreOut,
    status_code=status.HTTP_200_OK,
    summary="Restore a gateway segment by excluding the wrong revision",
    responses={
        200: {"description": "Whole range restored atomically (some minutes may be missing)"},
        404: {"description": "Unknown gateway"},
        422: {"description": "Invalid minute range or bad revision"},
        500: {"description": "Write failure; the previous reports are preserved (rollback)"},
    },
)
@router.post("/restore", response_model=RestoreOut, status_code=status.HTTP_200_OK,
             include_in_schema=False)
def restore_reports(payload: RestoreIn, service: ServiceDep) -> RestoreOut:
    try:
        outcome = service.restore_reports(
            gateway_id=payload.gateway_id,
            start_minute=payload.start_minute,
            end_minute=payload.end_minute,
            bad_revision=payload.bad_revision,
        )
    except UnknownGateway as exc:
        raise _http_error(status.HTTP_404_NOT_FOUND, "unknown_gateway", str(exc)) from exc
    except InvalidReport as exc:
        raise _http_error(
            status.HTTP_422_UNPROCESSABLE_ENTITY, "invalid_restore", str(exc)
        ) from exc
    return _restore_response(outcome)


@router.get(
    "/restorations",
    response_model=list[RestorationSummaryOut],
    summary="List committed report restorations (newest first)",
)
def list_restorations(service: ServiceDep) -> list[RestorationSummaryOut]:
    return [
        RestorationSummaryOut(
            restoration_id=row["restoration_id"],
            gateway_id=row["gateway_id"],
            start=iso_minute(row["start_minute"]),
            end=iso_minute(row["end_minute"]),
            bad_revision=row["bad_revision"],
            status=row["status"],
            applied_at=row["applied_at"],
            minutes_total=row["minutes_total"],
            minutes_restored=row["minutes_restored"],
            minutes_missing=row["minutes_missing"],
        )
        for row in service.list_restorations()
    ]


@router.get(
    "/restorations/{restoration_id}",
    response_model=RestorationDetailOut,
    summary="Fetch one restoration with its per-minute resolution",
    responses={404: {"description": "Restoration not found"}},
)
def get_restoration(
    service: ServiceDep,
    restoration_id: str = Path(min_length=1, max_length=64, pattern=r"^[A-Za-z0-9_-]+$"),
) -> RestorationDetailOut:
    row = service.get_restoration(restoration_id)
    if row is None:
        raise _http_error(
            status.HTTP_404_NOT_FOUND,
            "restoration_not_found",
            f"no restoration {restoration_id!r}",
        )
    return RestorationDetailOut(
        restoration_id=row["restoration_id"],
        gateway_id=row["gateway_id"],
        start=iso_minute(row["start_minute"]),
        end=iso_minute(row["end_minute"]),
        bad_revision=row["bad_revision"],
        status=row["status"],
        applied_at=row["applied_at"],
        minutes_total=row["minutes_total"],
        minutes_restored=row["minutes_restored"],
        minutes_missing=row["minutes_missing"],
        result=row["result"],
    )


@router.post(
    "/clearances",
    response_model=ClearanceOut,
    summary="Apply for a release clearance",
    responses={
        201: {"description": "Clearance granted now"},
        200: {"description": "Clearance already issued; original decision replayed"},
        409: {"description": "Denied: missing reports, no traffic, or 5xx ratio too high"},
    },
)
def apply_clearance(
    payload: ClearanceIn,
    service: ServiceDep,
    response: Response,
) -> ClearanceOut:
    outcome = service.request_clearance(
        release_id=payload.release_id, wait_seconds=payload.wait_seconds
    )
    response.status_code = outcome.http_status
    return _clearance_response(outcome)


@router.get(
    "/clearances/{release_id}",
    response_model=ClearanceOut,
    summary="Look up the clearance decision for a release",
    responses={404: {"description": "No clearance has been requested for this release"}},
)
def get_clearance(release_id: ReleaseId, service: ServiceDep) -> ClearanceOut:
    outcome = service.lookup(release_id)
    if outcome is None:
        raise _http_error(
            status.HTTP_404_NOT_FOUND,
            "clearance_not_found",
            f"no clearance was ever issued for release {release_id!r}",
        )
    return _clearance_response(outcome)


@router.post(
    "/credentials/verify",
    response_model=VerifyOut,
    summary="Verify that a credential was issued for a release",
)
def verify_credential(payload: VerifyIn, service: ServiceDep) -> VerifyOut:
    return VerifyOut(
        release_id=payload.release_id,
        valid=service.verify_credential(payload.release_id, payload.credential),
    )
