"""Tests for wrong-revision range restoration and version history.

Covers the task contract:

* the legacy ``reports`` table is the starting point of version history;
* each minute is resolved to the highest booked, non-excluded revision and a
  minute with no usable version is reported missing (缺报);
* the whole inclusive range applies atomically; a write failure leaves the
  previous reports and no exclusion behind;
* late/retransmitted wrong revisions inside a restored range are refused;
* the other gateway keeps reporting during a restore and CI-style snapshots
  never observe a half-restored segment;
* the effect and the exclusion policy survive a process restart;
* already-issued credentials and the original version basis stay queryable.
"""

from __future__ import annotations

import sqlite3
import threading
import time
from datetime import datetime, timedelta, timezone
from decimal import Decimal

import pytest
from fastapi.testclient import TestClient

from app.config import Settings
from app.db import Database
from app.domain import iso_minute, resolve_restoration, VersionRecord, RestorationExclusion
from app.main import create_app
from app.service import ClearanceService


# -- helpers ---------------------------------------------------------------

def iso(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:00Z")


def boundary(clock, offset_minutes: int) -> datetime:
    """The UTC minute boundary ``offset_minutes`` before the fake clock."""

    return clock.now().replace(second=0, microsecond=0) - timedelta(minutes=offset_minutes)


def epoch(dt: datetime) -> int:
    return int(dt.astimezone(timezone.utc).timestamp()) // 60 * 60


def make_service(settings: Settings, db: Database, clock) -> ClearanceService:
    return ClearanceService(
        settings,
        db,
        clock=clock.now,
        monotonic=clock.monotonic,
        sleep=clock.advance,
    )


def seed_versions(service, minutes, gateway="gateway-a", good=1, bad=2):
    """Book a good revision then the post-upgrade wrong revision per minute."""

    for minute in minutes:
        assert service.ingest(
            gateway_id=gateway, minute=minute, revision=good,
            requests=1000, errors=10,
        ).accepted
        assert service.ingest(
            gateway_id=gateway, minute=minute, revision=bad,
            requests=99999, errors=90000,
        ).accepted


# -- pure resolver ---------------------------------------------------------

def test_resolve_picks_highest_non_excluded_and_reports_missing():
    t = datetime(2026, 12, 7, 0, 0, tzinfo=timezone.utc)
    m0, m1 = epoch(t), epoch(t) + 60
    versions = [
        VersionRecord(1, "gw-a", m0, 1, 100, 1, t),
        VersionRecord(2, "gw-a", m0, 2, 999, 900, t),
        VersionRecord(3, "gw-a", m1, 2, 999, 900, t),
    ]
    exclusions = [
        RestorationExclusion("rst-1", "gw-a", 2, m0, m1),
    ]
    resolved = resolve_restoration(minutes=[m0, m1], versions=versions, exclusions=exclusions)
    assert [(r.minute_start, r.state, r.revision) for r in resolved] == [
        (m0, "restored", 1),   # rev 2 excluded -> fall back to rev 1
        (m1, "missing", None),  # only rev 2, excluded -> 缺报
    ]


def test_resolve_honours_prior_exclusion_outside_its_range():
    t = datetime(2026, 12, 7, 0, 0, tzinfo=timezone.utc)
    m0, m1 = epoch(t), epoch(t) + 120
    versions = [VersionRecord(1, "gw-a", m1, 2, 10, 0, t)]
    exclusions = [RestorationExclusion("rst-old", "gw-a", 2, m0, m0)]
    resolved = resolve_restoration(minutes=[m1], versions=versions, exclusions=exclusions)
    assert resolved[0].state == "restored" and resolved[0].revision == 2


# -- migration from an old database ---------------------------------------

def test_initialize_seeds_version_history_from_existing_reports(tmp_path, clock):
    old_path = str(tmp_path / "old_clearance.db")
    m_old_bad = epoch(boundary(clock, 11))
    m_old_good = epoch(boundary(clock, 10))
    conn = sqlite3.connect(old_path)
    conn.executescript(
        """
        CREATE TABLE reports (
            gateway_id TEXT NOT NULL,
            minute_start INTEGER NOT NULL,
            revision INTEGER NOT NULL CHECK (revision >= 1),
            request_count INTEGER NOT NULL CHECK (request_count >= 0),
            error_count INTEGER NOT NULL
                CHECK (error_count >= 0 AND error_count <= request_count),
            received_at TEXT NOT NULL,
            PRIMARY KEY (gateway_id, minute_start)
        );
        CREATE TABLE clearances (
            release_id TEXT PRIMARY KEY, credential TEXT NOT NULL UNIQUE,
            issued_at TEXT NOT NULL, window_start INTEGER NOT NULL,
            window_end INTEGER NOT NULL, window_minutes INTEGER NOT NULL,
            total_requests INTEGER NOT NULL, total_errors INTEGER NOT NULL,
            error_ratio TEXT NOT NULL, max_error_ratio TEXT NOT NULL,
            gateway_ids TEXT NOT NULL, revisions TEXT NOT NULL
        );
        CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
        INSERT INTO reports VALUES
            ('gateway-a', %(bad_m)s, 2, 99999, 90000,
             '2026-12-06T14:19:00.000000+00:00'),
            ('gateway-a', %(good_m)s, 1, 1000, 10,
             '2026-12-06T14:20:00.000000+00:00');
        INSERT INTO meta VALUES ('credential_signing_key', 'old-key-not-used-here');
        """ % {"bad_m": m_old_bad, "good_m": m_old_good}
    )
    conn.commit()
    conn.close()

    db = Database(old_path)
    db.initialize()
    versions = db.fetch_versions("gateway-a")
    # The existing rows in the old database are the starting point of history,
    # in their original booking order.
    assert [(v.minute_start, v.revision) for v in versions] == [
        (m_old_bad, 2),
        (m_old_good, 1),
    ]

    settings = Settings(database_path=old_path, max_error_ratio=Decimal("0.05"))
    service = make_service(settings, db, clock)
    outcome = service.restore_reports(
        gateway_id="gateway-a",
        start_minute=datetime.fromtimestamp(m_old_bad, tz=timezone.utc),
        end_minute=datetime.fromtimestamp(m_old_good, tz=timezone.utc),
        bad_revision=2,
    )
    assert outcome.minutes_total == 2
    assert outcome.restored_count == 1 and outcome.missing_count == 1
    # The bad legacy slot has no other version -> its effective row is removed.
    effective = db.fetch_reports([m_old_bad, m_old_good], ["gateway-a"])
    assert [(r.minute_start, r.revision, r.request_count) for r in effective] == [
        (m_old_good, 1, 1000)
    ]
    # History itself is never rewritten by a restore.
    assert len(db.fetch_versions("gateway-a")) == 2

    # Initialising again must not duplicate the backfilled history.
    db.initialize()
    assert len(db.fetch_versions("gateway-a")) == 2


# -- service-level restoration --------------------------------------------

def test_restore_falls_back_to_highest_good_revision(service, clock):
    minutes = [boundary(clock, off) for off in range(12, 6, -1)]  # 7..12 min ago
    seed_versions(service, minutes)

    before = service.report_range_view(
        gateway_id="gateway-a", start_minute=minutes[0], end_minute=minutes[-1]
    )
    assert all(item.revision == 2 and item.request_count == 99999 for item in before.items)

    outcome = service.restore_reports(
        gateway_id="gateway-a",
        start_minute=minutes[0],
        end_minute=minutes[-1],
        bad_revision=2,
    )
    assert outcome.restoration_id.startswith("rst_")
    assert outcome.minutes_total == 6
    assert outcome.restored_count == 6 and outcome.missing_count == 0
    assert [item.revision for item in outcome.items] == [1] * 6

    after = service.report_range_view(
        gateway_id="gateway-a", start_minute=minutes[0], end_minute=minutes[-1]
    )
    assert all(item.reported and item.revision == 1 for item in after.items)
    assert all(item.request_count == 1000 and item.error_count == 10 for item in after.items)

    stored = service.get_restoration(outcome.restoration_id)
    assert stored["bad_revision"] == 2 and stored["minutes_restored"] == 6
    assert service.list_restorations()[0]["restoration_id"] == outcome.restoration_id


def test_restore_marks_minutes_without_usable_version_as_missing(service, clock):
    m0 = boundary(clock, 12)  # good rev1 + bad rev2
    m1 = boundary(clock, 11)  # only bad rev2
    m2 = boundary(clock, 10)  # nothing at all
    m3 = boundary(clock, 9)   # good rev1 + bad rev2
    service.ingest(gateway_id="gateway-a", minute=m0, revision=1, requests=1000, errors=10)
    service.ingest(gateway_id="gateway-a", minute=m0, revision=2, requests=99999, errors=90000)
    service.ingest(gateway_id="gateway-a", minute=m1, revision=2, requests=99999, errors=90000)
    service.ingest(gateway_id="gateway-a", minute=m3, revision=1, requests=2000, errors=20)
    service.ingest(gateway_id="gateway-a", minute=m3, revision=2, requests=99999, errors=90000)

    outcome = service.restore_reports(
        gateway_id="gateway-a", start_minute=m0, end_minute=m3, bad_revision=2
    )
    assert outcome.restored_count == 2 and outcome.missing_count == 2
    assert outcome.missing_minutes == [iso(m1), iso(m2)]

    view = service.report_range_view(gateway_id="gateway-a", start_minute=m0, end_minute=m3)
    by_minute = {item.minute_start: item for item in view.items}
    assert by_minute[epoch(m0)].revision == 1
    assert by_minute[epoch(m1)].reported is False and by_minute[epoch(m1)].revision is None
    assert by_minute[epoch(m2)].reported is False
    assert by_minute[epoch(m3)].revision == 1 and by_minute[epoch(m3)].request_count == 2000


def test_late_and_retransmitted_wrong_revision_is_refused_after_restore(service, clock):
    minutes = [boundary(clock, off) for off in range(8, 4, -1)]
    seed_versions(service, minutes)
    outcome = service.restore_reports(
        gateway_id="gateway-a", start_minute=minutes[0], end_minute=minutes[-1], bad_revision=2
    )
    slot = minutes[0]

    # Late arrival of the wrong revision for a restored minute: refused even
    # though revision 2 is newer than the restored effective revision 1.
    late_bad = service.ingest(
        gateway_id="gateway-a", minute=slot, revision=2, requests=1, errors=1
    )
    assert late_bad.accepted is False
    assert late_bad.stored_revision == 1
    assert late_bad.reason == "excluded_wrong_revision"

    # Retransmission of the original bad copy is refused for the same reason.
    retrans_bad = service.ingest(
        gateway_id="gateway-a", minute=slot, revision=2, requests=99999, errors=90000
    )
    assert retrans_bad.accepted is False
    assert retrans_bad.reason == "excluded_wrong_revision"

    # Retransmission of the good version already in history is idempotent.
    retrans_good = service.ingest(
        gateway_id="gateway-a", minute=slot, revision=1, requests=1000, errors=10
    )
    assert retrans_good.accepted is False
    assert retrans_good.reason == "duplicate_version"
    assert retrans_good.stored_revision == 1

    # A genuinely new, non-excluded revision still follows the original
    # higher-revision booking order.
    newer_good = service.ingest(
        gateway_id="gateway-a", minute=slot, revision=3, requests=1200, errors=12
    )
    assert newer_good.accepted is True and newer_good.reason == "booked"
    row = service.db.fetch_reports([epoch(slot)], ["gateway-a"])[0]
    assert row.revision == 3 and row.request_count == 1200

    # The exclusion is scoped to the restored range: the same revision number
    # for a minute outside it is a normal version chain slot.
    outside = boundary(clock, 30)
    outside_ingest = service.ingest(
        gateway_id="gateway-a", minute=outside, revision=2, requests=500, errors=0
    )
    assert outside_ingest.accepted is True


def test_restore_validation(service, clock):
    m = boundary(clock, 5)
    with pytest.raises(Exception, match="unknown gateway"):
        service.restore_reports(
            gateway_id="gateway-c", start_minute=m, end_minute=m, bad_revision=2
        )
    with pytest.raises(Exception, match="exact UTC minute boundar"):
        service.restore_reports(
            gateway_id="gateway-a",
            start_minute=m.replace(second=30),
            end_minute=m,
            bad_revision=2,
        )
    with pytest.raises(Exception, match="start_minute must be at or before"):
        service.restore_reports(
            gateway_id="gateway-a", start_minute=m, end_minute=boundary(clock, 6),
            bad_revision=2,
        )
    with pytest.raises(Exception, match="future minute"):
        service.restore_reports(
            gateway_id="gateway-a",
            start_minute=clock.now().replace(second=0, microsecond=0) + timedelta(minutes=2),
            end_minute=clock.now().replace(second=0, microsecond=0) + timedelta(minutes=2),
            bad_revision=2,
        )
    with pytest.raises(Exception, match="retention"):
        old = boundary(clock, 25 * 60)  # 25 hours > default 24h retention
        service.restore_reports(
            gateway_id="gateway-a", start_minute=old, end_minute=old, bad_revision=2
        )


def test_failed_restore_rolls_back_and_keeps_original_reports(service, clock, monkeypatch):
    minutes = [boundary(clock, off) for off in range(6, 2, -1)]
    seed_versions(service, minutes)

    def boom(*args, **kwargs):
        raise RuntimeError("simulated write failure")

    monkeypatch.setattr(service.db, "insert_restoration", boom)
    with pytest.raises(RuntimeError, match="simulated write failure"):
        service.restore_reports(
            gateway_id="gateway-a", start_minute=minutes[0], end_minute=minutes[-1],
            bad_revision=2,
        )

    # Original (wrong, highest-revision) reports are still served.
    view = service.report_range_view(
        gateway_id="gateway-a", start_minute=minutes[0], end_minute=minutes[-1]
    )
    assert all(item.revision == 2 for item in view.items)
    # Neither the restoration record nor its exclusion policy committed.
    assert service.list_restorations() == []
    assert service.db.fetch_exclusions("gateway-a") == []

    monkeypatch.undo()
    outcome = service.restore_reports(
        gateway_id="gateway-a", start_minute=minutes[0], end_minute=minutes[-1], bad_revision=2
    )
    assert outcome.restored_count == len(minutes)


def test_restored_state_and_exclusion_survive_restart(settings, clock):
    db = Database(settings.database_path, settings.sqlite_busy_timeout_ms)
    db.initialize()
    service = make_service(settings, db, clock)
    minutes = [boundary(clock, off) for off in range(9, 4, -1)]
    seed_versions(service, minutes)
    outcome = service.restore_reports(
        gateway_id="gateway-a", start_minute=minutes[0], end_minute=minutes[-1], bad_revision=2
    )

    # Simulate a full process restart: fresh connections/service on same file.
    fresh_db = Database(settings.database_path, settings.sqlite_busy_timeout_ms)
    fresh_db.initialize()
    restarted = make_service(settings, fresh_db, clock)

    view = restarted.report_range_view(
        gateway_id="gateway-a", start_minute=minutes[0], end_minute=minutes[-1]
    )
    assert all(item.revision == 1 and item.request_count == 1000 for item in view.items)
    assert restarted.get_restoration(outcome.restoration_id) is not None

    # The exclusion policy is loaded from disk and still refuses the bad rev.
    refused = restarted.ingest(
        gateway_id="gateway-a", minute=minutes[0], revision=2, requests=1, errors=1
    )
    assert refused.accepted is False
    assert refused.reason == "excluded_wrong_revision"


# -- concurrency: restore vs the other gateway's catch-up -----------------

def test_restore_atomic_while_other_gateway_reports(settings, clock):
    n = 150
    current = clock.now().replace(second=0, microsecond=0)
    minutes = [current - timedelta(minutes=i) for i in range(n, 0, -1)]
    minute_epochs = [epoch(m) for m in minutes]
    gateway_a, gateway_b = "gateway-a", "gateway-b"

    seed_db = Database(settings.database_path, settings.sqlite_busy_timeout_ms)
    seed_db.initialize()
    seed_service = make_service(settings, seed_db, clock)
    seed_versions(seed_service, minutes, gateway=gateway_a)

    errors: list[str] = []
    snapshots: list[dict[int, int]] = []
    snapshot_lock = threading.Lock()
    stop_reader = threading.Event()

    def reader() -> None:
        reader_db = Database(settings.database_path, settings.sqlite_busy_timeout_ms)
        while not stop_reader.is_set():
            rows = reader_db.fetch_reports(minute_epochs, [gateway_a])
            with snapshot_lock:
                snapshots.append({row.minute_start: row.revision for row in rows})

    def catch_up() -> None:
        worker_db = Database(settings.database_path, settings.sqlite_busy_timeout_ms)
        worker = make_service(settings, worker_db, clock)
        for minute in minutes:
            try:
                result = worker.ingest(
                    gateway_id=gateway_b, minute=minute, revision=1,
                    requests=500, errors=1,
                )
                if not result.accepted:
                    errors.append(f"gateway-b report not accepted: {result.reason}")
            except Exception as exc:  # pragma: no cover - recorded for assertion
                errors.append(repr(exc))

    reader_thread = threading.Thread(target=reader, name="ci-reader")
    catcher_thread = threading.Thread(target=catch_up, name="other-gateway")
    reader_thread.start()
    catcher_thread.start()
    time.sleep(0.05)

    restore_service = make_service(
        settings, Database(settings.database_path, settings.sqlite_busy_timeout_ms), clock
    )
    outcome = restore_service.restore_reports(
        gateway_id=gateway_a, start_minute=minutes[0], end_minute=minutes[-1],
        bad_revision=2,
    )

    stop_reader.set()
    reader_thread.join(timeout=15)
    catcher_thread.join(timeout=40)
    assert not reader_thread.is_alive(), "reader thread did not stop"
    assert not catcher_thread.is_alive(), "catch-up thread did not finish"

    assert outcome.restored_count == n and outcome.missing_count == 0
    assert errors == [], errors

    # The other gateway's supplementary reports all landed in booking order.
    b_rows = seed_db.fetch_reports(minute_epochs, [gateway_b])
    assert len(b_rows) == n
    assert all(row.revision == 1 and row.request_count == 500 for row in b_rows)

    # Every CI-style snapshot is a complete pre-restore (rev 2) or post-restore
    # (rev 1) segment; a snapshot must never mix the two states.
    assert snapshots, "reader never sampled the database"
    for snapshot in snapshots:
        revisions = set(snapshot.values())
        assert revisions <= {1, 2}
        assert not ({1, 2} <= revisions), f"partial restore visible: {snapshot}"

    final_a = seed_db.fetch_reports(minute_epochs, [gateway_a])
    assert len(final_a) == n
    assert all(row.revision == 1 and row.request_count == 1000 for row in final_a)


# -- HTTP API --------------------------------------------------------------

@pytest.fixture()
def restore_api(tmp_path, clock, settings):
    db = Database(str(tmp_path / "restore_api.db"), settings.sqlite_busy_timeout_ms)
    db.initialize()
    service = make_service(settings, db, clock)
    app = create_app(settings, service=service)
    with TestClient(app) as client:
        yield client, clock, service


def test_restore_api_end_to_end_and_audit_endpoints(restore_api):
    client, clock, service = restore_api
    slots = [boundary(clock, off) for off in range(11, 5, -1)]  # 6 inclusive minutes

    # Good baseline revision 1, then the upgraded gateway's wrong revision 2.
    for minute in slots:
        response = client.post(
            "/api/v1/reports",
            json={
                "gateway_id": "gateway-a", "minute": iso(minute), "revision": 1,
                "requests": 1000, "errors5xx": 10,
            },
        )
        assert response.status_code == 202, response.text
        bad = client.post(
            "/api/v1/reports",
            json={
                "gateway_id": "gateway-a", "minute": iso(minute), "revision": 2,
                "requests": 99999, "errors5xx": 90000,
            },
        )
        assert bad.status_code == 202, bad.text

    before = client.get(
        "/api/v1/reports",
        params={"gateway_id": "gateway-a",
                "start_minute": iso(slots[0]), "end_minute": iso(slots[-1])},
    )
    assert before.status_code == 200
    before_body = before.json()
    assert before_body["reported_count"] == 6
    assert all(item["revision"] == 2 for item in before_body["items"])

    payload = {
        "gateway_id": "gateway-a",
        "start_minute": iso(slots[0]),
        "end_minute": iso(slots[-1]),
        "bad_revision": 2,
    }
    restored = client.post("/api/v1/reports/restore", json=payload)
    assert restored.status_code == 200, restored.text
    body = restored.json()
    assert body["status"] == "applied"
    assert body["minutes"] == 6
    assert body["restored_count"] == 6 and body["missing_count"] == 0
    assert all(item["state"] == "restored" and item["revision"] == 1 for item in body["items"])
    restoration_id = body["restoration_id"]

    # The alias path serves the same operation.
    alias = client.post("/api/v1/restore", json=payload)
    assert alias.status_code == 200 and alias.json()["restoration_id"] != restoration_id

    after = client.get(
        "/api/v1/reports",
        params={"gateway_id": "gateway-a",
                "start_minute": iso(slots[0]), "end_minute": iso(slots[-1])},
    ).json()
    assert all(item["revision"] == 1 and item["requests"] == 1000 for item in after["items"])

    # Wrong-version late retransmission is refused at the HTTP contract level.
    refused = client.post(
        "/api/v1/reports",
        json={"gateway_id": "gateway-a", "minute": iso(slots[0]), "revision": 2,
              "requests": 1, "errors5xx": 1},
    )
    assert refused.status_code == 202
    refused_body = refused.json()
    assert refused_body["accepted"] is False
    assert refused_body["reason"] == "excluded_wrong_revision"
    assert refused_body["stored_revision"] == 1

    # Version history (原依据) is queryable with exclusion flags.
    versions = client.get(
        "/api/v1/reports/versions",
        params={"gateway_id": "gateway-a", "minute": iso(slots[2])},
    )
    assert versions.status_code == 200, versions.text
    vbody = versions.json()
    by_revision = {v["revision"]: v for v in vbody["versions"]}
    assert set(by_revision) == {1, 2}
    assert by_revision[1]["excluded"] is False
    assert by_revision[2]["excluded"] is True
    assert by_revision[2]["exclusion_id"]

    # Restoration history list/detail.
    listing = client.get("/api/v1/restorations")
    assert listing.status_code == 200
    ids = {row["restoration_id"] for row in listing.json()}
    assert restoration_id in ids
    detail = client.get(f"/api/v1/restorations/{restoration_id}")
    assert detail.status_code == 200
    assert len(detail.json()["result"]) == 6
    assert client.get("/api/v1/restorations/does-not-exist").status_code == 404


def test_restore_api_validation_and_unknown_gateway(restore_api):
    client, clock, _ = restore_api
    m = iso(boundary(clock, 5))
    assert client.post(
        "/api/v1/reports/restore",
        json={"gateway_id": "gateway-c", "start_minute": m, "end_minute": m,
              "bad_revision": 2},
    ).status_code == 404
    assert client.post(
        "/api/v1/reports/restore",
        json={"gateway_id": "gateway-a", "start_minute": m, "end_minute": m,
              "bad_revision": 0},
    ).status_code == 422
    assert client.post(
        "/api/v1/reports/restore",
        json={"gateway_id": "gateway-a",
              "start_minute": m.replace(":00Z", ":30Z"),
              "end_minute": m, "bad_revision": 2},
    ).status_code == 422
    assert client.post(
        "/api/v1/reports/restore",
        json={"gateway_id": "gateway-a", "start_minute": "2026-12-06T14:20:00",
              "end_minute": m, "bad_revision": 2},
    ).status_code == 422  # naive timestamp rejected by the schema


def test_credential_issued_before_restore_remains_valid_and_queryable(restore_api):
    client, clock, _ = restore_api
    slots = [boundary(clock, off) for off in range(5, 0, -1)]  # live last 5 minutes

    for gateway in ("gateway-a", "gateway-b"):
        for minute in slots:
            response = client.post(
                "/api/v1/reports",
                json={"gateway_id": gateway, "minute": iso(minute), "revision": 1,
                      "requests": 1000, "errors5xx": 10},
            )
            assert response.status_code == 202

    granted = client.post(
        "/api/v1/clearances", json={"release_id": "rel-before-restore", "wait_seconds": 0}
    )
    assert granted.status_code == 201, granted.text
    credential = granted.json()["credential"]
    assert granted.json()["gateways"][0]["revisions"][iso(slots[0])] == 1

    # The upgrade floods gateway-a with wrong revision 2 over the same window.
    for minute in slots:
        client.post(
            "/api/v1/reports",
            json={"gateway_id": "gateway-a", "minute": iso(minute), "revision": 2,
                  "requests": 99999, "errors5xx": 90000},
        )

    restored = client.post(
        "/api/v1/reports/restore",
        json={"gateway_id": "gateway-a", "start_minute": iso(slots[0]),
              "end_minute": iso(slots[-1]), "bad_revision": 2},
    )
    assert restored.status_code == 200
    assert restored.json()["restored_count"] == 5

    # The original decision and credential are untouched and still verify.
    lookup = client.get("/api/v1/clearances/rel-before-restore")
    assert lookup.status_code == 200
    assert lookup.json()["credential"] == credential
    verify = client.post(
        "/api/v1/credentials/verify",
        json={"release_id": "rel-before-restore", "credential": credential},
    )
    assert verify.status_code == 200 and verify.json()["valid"] is True

    # The original basis revisions recorded in the credential snapshot stay 1.
    body = lookup.json()
    a_revisions = next(g for g in body["gateways"] if g["gateway_id"] == "gateway-a")["revisions"]
    assert all(value == 1 for value in a_revisions.values())
