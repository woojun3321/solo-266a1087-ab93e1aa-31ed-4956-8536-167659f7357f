"""HTTP API tests using FastAPI's TestClient and a deterministic clock."""

from datetime import datetime, timedelta, timezone

import pytest
from fastapi.testclient import TestClient

from app.config import Settings
from app.db import Database
from app.main import create_app
from app.service import ClearanceService


@pytest.fixture()
def api(tmp_path, clock, settings):
    db = Database(str(tmp_path / "api.db"), settings.sqlite_busy_timeout_ms)
    db.initialize()
    service = ClearanceService(
        settings, db, clock=clock.now, monotonic=clock.monotonic, sleep=clock.advance
    )
    app = create_app(settings, service=service)
    with TestClient(app) as client:
        yield client, clock, service


def _minute(clock, offset=-1):
    now = clock.now()
    return (now.replace(second=0, microsecond=0) + timedelta(minutes=offset)).strftime(
        "%Y-%m-%dT%H:%M:00Z"
    )


def _seed(client, clock, *, errors=0, revision=1, skip=()):
    slots = []
    for offset in range(-5, 0):
        slots.append(_minute(clock, offset))
    for gateway in ("gateway-a", "gateway-b"):
        for slot in slots:
            if (gateway, slot) in skip:
                continue
            response = client.post(
                "/api/v1/reports",
                json={
                    "gateway_id": gateway,
                    "minute": slot,
                    "revision": revision,
                    "requests": 100,
                    "errors5xx": errors,
                },
            )
            assert response.status_code == 202, response.text
    return slots


def test_health(api):
    client, _, _ = api
    assert client.get("/healthz").json() == {"status": "ok"}


def test_report_validation_errors(api):
    client, clock, _ = api
    base = {
        "gateway_id": "gateway-a",
        "minute": _minute(clock),
        "revision": 1,
        "requests": 10,
        "errors5xx": 0,
    }
    assert client.post("/api/v1/reports", json={**base, "gateway_id": "gw-x"}).status_code == 404
    assert (
        client.post("/api/v1/reports", json={**base, "errors5xx": 11}).status_code == 422
    )
    # naive timestamp rejected by schema
    assert (
        client.post(
            "/api/v1/reports",
            json={**base, "minute": base["minute"].replace("Z", "")},
        ).status_code
        == 422
    )
    # non-boundary minute rejected
    assert (
        client.post(
            "/api/v1/reports",
            json={**base, "minute": base["minute"].replace(":00Z", ":30Z")},
        ).status_code
        == 422
    )


def test_report_accepts_and_reports_stored_revision(api):
    client, clock, _ = api
    payload = {
        "gateway_id": "gateway-a",
        "minute": _minute(clock),
        "revision": 3,
        "requests": 10,
        "errors5xx": 1,
    }
    accepted = client.post("/api/v1/reports", json=payload).json()
    assert accepted["accepted"] is True and accepted["stored_revision"] == 3
    stale = client.post("/api/v1/reports", json={**payload, "revision": 2}).json()
    assert stale["accepted"] is False and stale["stored_revision"] == 3


def test_clearance_grant_then_replay(api):
    client, clock, _ = api
    _seed(client, clock, errors=4)
    first = client.post("/api/v1/clearances", json={"release_id": "r-1"})
    assert first.status_code == 201
    body = first.json()
    assert body["granted"] is True and body["replayed"] is False
    assert body["window"]["minutes"] == 5
    credential = body["credential"]

    replay = client.post("/api/v1/clearances", json={"release_id": "r-1"})
    assert replay.status_code == 200
    assert replay.json()["credential"] == credential
    assert replay.json()["replayed"] is True

    lookup = client.get("/api/v1/clearances/r-1")
    assert lookup.status_code == 200
    assert lookup.json()["credential"] == credential
    assert client.get("/api/v1/clearances/never").status_code == 404


def test_clearance_denied_missing_and_zero_wait(api):
    client, clock, _ = api
    missing = _minute(clock, -1)
    _seed(client, clock, skip={("gateway-b", missing)})
    response = client.post("/api/v1/clearances", json={"release_id": "r-miss"})
    assert response.status_code == 409
    body = response.json()
    assert body["granted"] is False
    assert body["reason"] == "missing_reports"
    assert any("gateway-b" in m for m in body["missing_reports"])


def test_clearance_denied_when_no_traffic(api):
    client, clock, _ = api
    _seed(client, clock, errors=0)
    # overwrite every slot with zero traffic using newer revisions
    for gateway in ("gateway-a", "gateway-b"):
        for offset in range(-5, 0):
            client.post(
                "/api/v1/reports",
                json={
                    "gateway_id": gateway,
                    "minute": _minute(clock, offset),
                    "revision": 2,
                    "requests": 0,
                    "errors5xx": 0,
                },
            )
    response = client.post("/api/v1/clearances", json={"release_id": "r-zero"})
    assert response.status_code == 409
    assert response.json()["reason"] == "no_requests"


def test_clearance_denied_when_ratio_exceeded(api):
    client, clock, _ = api
    _seed(client, clock, errors=6)  # 6% > 5%
    response = client.post("/api/v1/clearances", json={"release_id": "r-hot"})
    assert response.status_code == 409
    body = response.json()
    assert body["reason"] == "error_ratio_exceeded"
    assert body["credential"] is None


def test_concurrent_requests_only_one_credential(tmp_path, settings, clock):
    """Fire many concurrent applications for one release.

    Each uses its own service/connection pool but shares the SQLite file,
    mimicking multiple workers. Exactly one credential must be persisted.
    """
    import concurrent.futures

    db_path = str(tmp_path / "race.db")
    Database(db_path, settings.sqlite_busy_timeout_ms).initialize()

    def worker(release_id):
        db = Database(db_path, settings.sqlite_busy_timeout_ms)
        svc = ClearanceService(
            settings, db, clock=clock.now, monotonic=clock.monotonic, sleep=clock.advance
        )
        outcome = svc.request_clearance(release_id=release_id)
        return outcome.outcome, outcome.clearance["credential"]

    # Seed using one service.
    seed_db = Database(db_path, settings.sqlite_busy_timeout_ms)
    seed_svc = ClearanceService(
        settings, seed_db, clock=clock.now, monotonic=clock.monotonic, sleep=clock.advance
    )
    minutes = [clock.now().replace(second=0, microsecond=0) - timedelta(minutes=i) for i in range(5, 0, -1)]
    for gw in settings.gateway_ids:
        for m in minutes:
            seed_svc.ingest(
                gateway_id=gw, minute=m, revision=1, requests=100, errors=1
            )

    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
        results = list(pool.map(worker, ["race"] * 8))

    outcomes = [r[0] for r in results]
    credentials = {r[1] for r in results}
    assert credentials, "a credential should have been issued"
    assert len(credentials) == 1, f"exactly one credential expected, got {credentials}"
    assert outcomes.count("granted") == 1
    assert outcomes.count("existing") == len(results) - 1

    stored = seed_svc.get_clearance("race")
    assert stored["credential"] == credentials.pop()
