"""HTTP API for the release clearance service.

Endpoints
---------
POST /api/v1/reports                     ingest a per-gateway minute report
POST /api/v1/clearances                  apply for a release clearance
GET  /api/v1/clearances/{release_id}     fetch a decision (survives restarts)
POST /api/v1/credentials/verify          verify a credential
GET  /healthz                            liveness/readiness
"""

from __future__ import annotations

import re
from datetime import datetime
from typing import Annotated

from fastapi import APIRouter, Depends, HTTPException, Path, Request, Response, status
from pydantic import BaseModel, ConfigDict, Field, field_validator

from .domain import iso_minute
from .service import ClearanceOutcome, ClearanceService, InvalidReport, UnknownGateway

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
        accepted, stored_revision = service.ingest(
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
        accepted=accepted,
        gateway_id=payload.gateway_id,
        minute=iso_minute(int(payload.minute.timestamp()) // 60 * 60),
        stored_revision=stored_revision,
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
