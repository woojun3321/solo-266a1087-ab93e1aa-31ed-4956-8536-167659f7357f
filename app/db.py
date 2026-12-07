"""SQLite persistence for reports, clearances and service metadata."""

from __future__ import annotations

import json
import os
import sqlite3
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Iterator, Sequence

from .domain import ReportRecord, RestorationExclusion, VersionRecord


def to_iso(value: datetime) -> str:
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc).isoformat(timespec="microseconds")


def from_iso(value: str) -> datetime:
    return datetime.fromisoformat(value)


@dataclass(frozen=True)
class ClearanceData:
    release_id: str
    credential: str
    issued_at: str
    window_start: int
    window_end: int
    window_minutes: int
    total_requests: int
    total_errors: int
    error_ratio: str
    max_error_ratio: str
    gateway_ids: tuple[str, ...]
    revisions: dict[str, dict[str, int]]


_SCHEMA = """
CREATE TABLE IF NOT EXISTS reports (
    gateway_id    TEXT    NOT NULL,
    minute_start  INTEGER NOT NULL,
    revision      INTEGER NOT NULL CHECK (revision >= 1),
    request_count INTEGER NOT NULL CHECK (request_count >= 0),
    error_count   INTEGER NOT NULL
                  CHECK (error_count >= 0 AND error_count <= request_count),
    received_at   TEXT    NOT NULL,
    PRIMARY KEY (gateway_id, minute_start)
);
CREATE INDEX IF NOT EXISTS idx_reports_minute_start ON reports (minute_start);

-- Append-only version history. Every booked revision is kept here so that a
-- wrong revision can later be excluded and an earlier good revision restored.
-- ``id`` is the original booking order (入账顺序). The legacy ``reports``
-- table is the materialised *effective* view; its rows are backfilled into
-- this table once when an old database is opened by the new code.
CREATE TABLE IF NOT EXISTS report_versions (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    gateway_id    TEXT    NOT NULL,
    minute_start  INTEGER NOT NULL,
    revision      INTEGER NOT NULL CHECK (revision >= 1),
    request_count INTEGER NOT NULL CHECK (request_count >= 0),
    error_count   INTEGER NOT NULL
                  CHECK (error_count >= 0 AND error_count <= request_count),
    received_at   TEXT    NOT NULL,
    UNIQUE (gateway_id, minute_start, revision)
);
CREATE INDEX IF NOT EXISTS idx_report_versions_lookup
    ON report_versions (gateway_id, minute_start, revision);
CREATE INDEX IF NOT EXISTS idx_report_versions_minute
    ON report_versions (minute_start);

-- Committed range restorations. Each row is also the exclusion policy for the
-- named wrong revision over its inclusive minute range: late or retransmitted
-- reports carrying that revision for a covered minute are refused on ingest.
CREATE TABLE IF NOT EXISTS report_restorations (
    restoration_id    TEXT    PRIMARY KEY,
    gateway_id         TEXT    NOT NULL,
    start_minute       INTEGER NOT NULL,
    end_minute         INTEGER NOT NULL,
    bad_revision       INTEGER NOT NULL CHECK (bad_revision >= 1),
    status             TEXT    NOT NULL,
    created_at         TEXT    NOT NULL,
    applied_at         TEXT    NOT NULL,
    minutes_total      INTEGER NOT NULL,
    minutes_restored   INTEGER NOT NULL,
    minutes_missing    INTEGER NOT NULL,
    result_json        TEXT    NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_report_restorations_gateway
    ON report_restorations (gateway_id, applied_at);

CREATE TABLE IF NOT EXISTS clearances (
    release_id       TEXT    PRIMARY KEY,
    credential       TEXT    NOT NULL UNIQUE,
    issued_at        TEXT    NOT NULL,
    window_start     INTEGER NOT NULL,
    window_end       INTEGER NOT NULL,
    window_minutes   INTEGER NOT NULL,
    total_requests   INTEGER NOT NULL,
    total_errors     INTEGER NOT NULL,
    error_ratio      TEXT    NOT NULL,
    max_error_ratio  TEXT    NOT NULL,
    gateway_ids      TEXT    NOT NULL,
    revisions        TEXT    NOT NULL
);

CREATE TABLE IF NOT EXISTS meta (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
"""


class Database:
    """Thin SQLite wrapper.

    A connection is opened per operation so synchronous endpoints can run in
    FastAPI's thread pool. Writes use ``BEGIN IMMEDIATE`` so transactions are
    serialised across threads *and* across processes sharing the database file,
    which is what gives "first clearance wins" its atomicity.
    """

    def __init__(self, path: str, busy_timeout_ms: int = 5000) -> None:
        self.path = path
        self.busy_timeout_ms = busy_timeout_ms

    def _connect(self) -> sqlite3.Connection:
        connection = sqlite3.connect(
            self.path,
            timeout=self.busy_timeout_ms / 1000.0,
            isolation_level=None,
        )
        connection.row_factory = sqlite3.Row
        connection.execute(f"PRAGMA busy_timeout = {int(self.busy_timeout_ms)}")
        connection.execute("PRAGMA foreign_keys = ON")
        connection.execute("PRAGMA synchronous = NORMAL")
        return connection

    @contextmanager
    def _connection(self) -> Iterator[sqlite3.Connection]:
        connection = self._connect()
        try:
            yield connection
        finally:
            connection.close()

    @contextmanager
    def transaction(self) -> Iterator[sqlite3.Connection]:
        """Exclusive write transaction, rolled back on any exception."""

        with self._connection() as connection:
            connection.execute("BEGIN IMMEDIATE")
            try:
                yield connection
            except BaseException:
                connection.execute("ROLLBACK")
                raise
            else:
                connection.execute("COMMIT")

    def initialize(self) -> None:
        if self.path != ":memory:":
            os.makedirs(os.path.dirname(os.path.abspath(self.path)), exist_ok=True)
        with self._connection() as connection:
            connection.execute("PRAGMA journal_mode = WAL")
            connection.executescript(_SCHEMA)
            # Seed version history from the reports already present in an old
            # database: those existing rows are the starting point of the
            # version history. Idempotent: versions booked afterwards already
            # carry their own (gateway, minute, revision) unique key.
            connection.execute(
                "INSERT OR IGNORE INTO report_versions "
                "(gateway_id, minute_start, revision, request_count, "
                " error_count, received_at) "
                "SELECT gateway_id, minute_start, revision, request_count, "
                "       error_count, received_at "
                "FROM reports"
            )

    # -- metadata ---------------------------------------------------------
    def ensure_signing_key(self) -> str:
        """Return the persistent credential-signing key, creating it once.

        Persisting it keeps issued credentials verifiable across restarts.
        """

        with self.transaction() as connection:
            row = connection.execute(
                "SELECT value FROM meta WHERE key = 'credential_signing_key'"
            ).fetchone()
            if row is not None:
                return row["value"]
            key = os.urandom(32).hex()
            connection.execute(
                "INSERT INTO meta (key, value) VALUES ('credential_signing_key', ?)",
                (key,),
            )
            return key

    # -- reports ----------------------------------------------------------
    def record_report(
        self,
        *,
        gateway_id: str,
        minute_start: int,
        revision: int,
        request_count: int,
        error_count: int,
        received_at: datetime,
        connection: sqlite3.Connection | None = None,
    ) -> tuple[bool, int, str]:
        """Book a report into the version ledger and materialise the view.

        Returns ``(accepted, stored_revision, reason)`` where ``reason`` is
        one of ``booked``, ``duplicate_version`` (a retransmission of a
        version already in the history), ``stale_revision`` (an older
        revision than the currently effective one) or
        ``excluded_wrong_revision`` (the revision was named as a wrong
        version by a committed restoration covering this minute).

        The append-only ``report_versions`` ledger keeps every booked
        revision in booking order; ``reports`` stays the materialised
        effective view consumed by evaluation and the report query API.
        """

        if connection is None:
            with self.transaction() as conn:
                return self.record_report(
                    gateway_id=gateway_id,
                    minute_start=minute_start,
                    revision=revision,
                    request_count=request_count,
                    error_count=error_count,
                    received_at=received_at,
                    connection=conn,
                )

        row = connection.execute(
            "SELECT revision FROM reports WHERE gateway_id = ? AND minute_start = ?",
            (gateway_id, minute_start),
        ).fetchone()
        effective_revision = row["revision"] if row is not None else None

        # A committed restoration excludes this wrong revision over a range
        # covering the minute: late arrivals and retransmissions are refused
        # even when their revision is newer than the restored effective one.
        excluded = connection.execute(
            "SELECT restoration_id FROM report_restorations "
            "WHERE gateway_id = ? AND bad_revision = ? "
            "AND start_minute <= ? AND end_minute >= ? LIMIT 1",
            (gateway_id, revision, minute_start, minute_start),
        ).fetchone()
        if excluded is not None:
            return (
                False,
                effective_revision if effective_revision is not None else 0,
                "excluded_wrong_revision",
            )

        # Retransmission of a version already present in the ledger is an
        # idempotent no-op (the original booking order is preserved).
        version = connection.execute(
            "SELECT id FROM report_versions "
            "WHERE gateway_id = ? AND minute_start = ? AND revision = ?",
            (gateway_id, minute_start, revision),
        ).fetchone()
        if version is not None:
            return (
                False,
                effective_revision if effective_revision is not None else revision,
                "duplicate_version",
            )

        if row is not None and revision <= effective_revision:
            return False, effective_revision, "stale_revision"

        connection.execute(
            "INSERT INTO report_versions "
            "(gateway_id, minute_start, revision, request_count, error_count, received_at) "
            "VALUES (?, ?, ?, ?, ?, ?)",
            (
                gateway_id,
                minute_start,
                revision,
                request_count,
                error_count,
                to_iso(received_at),
            ),
        )
        if row is None:
            connection.execute(
                "INSERT INTO reports "
                "(gateway_id, minute_start, revision, request_count, error_count, received_at) "
                "VALUES (?, ?, ?, ?, ?, ?)",
                (
                    gateway_id,
                    minute_start,
                    revision,
                    request_count,
                    error_count,
                    to_iso(received_at),
                ),
            )
        else:
            connection.execute(
                "UPDATE reports SET revision = ?, request_count = ?, error_count = ?, "
                "received_at = ? WHERE gateway_id = ? AND minute_start = ?",
                (
                    revision,
                    request_count,
                    error_count,
                    to_iso(received_at),
                    gateway_id,
                    minute_start,
                ),
            )
        return True, revision, "booked"

    def fetch_versions(
        self,
        gateway_id: str,
        *,
        minute_start: int | None = None,
        start_minute: int | None = None,
        end_minute: int | None = None,
        connection: sqlite3.Connection | None = None,
    ) -> list[VersionRecord]:
        """Return ledger versions in original booking order (``id`` ascending)."""

        clauses = ["gateway_id = ?"]
        params: list[object] = [gateway_id]
        if minute_start is not None:
            clauses.append("minute_start = ?")
            params.append(minute_start)
        if start_minute is not None:
            clauses.append("minute_start >= ?")
            params.append(start_minute)
        if end_minute is not None:
            clauses.append("minute_start <= ?")
            params.append(end_minute)
        sql = (
            "SELECT id, gateway_id, minute_start, revision, request_count, "
            "error_count, received_at FROM report_versions "
            f"WHERE {' AND '.join(clauses)} ORDER BY id"
        )
        if connection is None:
            with self._connection() as conn:
                rows = conn.execute(sql, params).fetchall()
        else:
            rows = connection.execute(sql, params).fetchall()
        return [
            VersionRecord(
                id=row["id"],
                gateway_id=row["gateway_id"],
                minute_start=row["minute_start"],
                revision=row["revision"],
                request_count=row["request_count"],
                error_count=row["error_count"],
                received_at=from_iso(row["received_at"]),
            )
            for row in rows
        ]

    def fetch_exclusions(
        self, gateway_id: str, connection: sqlite3.Connection | None = None
    ) -> list[RestorationExclusion]:
        sql = (
            "SELECT restoration_id, gateway_id, bad_revision, start_minute, end_minute "
            "FROM report_restorations WHERE gateway_id = ?"
        )
        if connection is None:
            with self._connection() as conn:
                rows = conn.execute(sql, (gateway_id,)).fetchall()
        else:
            rows = connection.execute(sql, (gateway_id,)).fetchall()
        return [
            RestorationExclusion(
                restoration_id=row["restoration_id"],
                gateway_id=row["gateway_id"],
                bad_revision=row["bad_revision"],
                start_minute=row["start_minute"],
                end_minute=row["end_minute"],
            )
            for row in rows
        ]

    def materialize_report(
        self,
        connection: sqlite3.Connection,
        *,
        gateway_id: str,
        minute_start: int,
        revision: int,
        request_count: int,
        error_count: int,
        received_at: datetime,
    ) -> None:
        """Point the effective ``reports`` row at a restored version (upsert)."""

        connection.execute(
            "INSERT INTO reports "
            "(gateway_id, minute_start, revision, request_count, error_count, received_at) "
            "VALUES (?, ?, ?, ?, ?, ?) "
            "ON CONFLICT(gateway_id, minute_start) DO UPDATE SET "
            "revision = excluded.revision, "
            "request_count = excluded.request_count, "
            "error_count = excluded.error_count, "
            "received_at = excluded.received_at",
            (
                gateway_id,
                minute_start,
                revision,
                request_count,
                error_count,
                to_iso(received_at),
            ),
        )

    def remove_report(
        self, connection: sqlite3.Connection, *, gateway_id: str, minute_start: int
    ) -> None:
        """Remove the effective row for a minute that has no usable version."""

        connection.execute(
            "DELETE FROM reports WHERE gateway_id = ? AND minute_start = ?",
            (gateway_id, minute_start),
        )

    def insert_restoration(
        self,
        connection: sqlite3.Connection,
        *,
        restoration_id: str,
        gateway_id: str,
        start_minute: int,
        end_minute: int,
        bad_revision: int,
        status: str,
        created_at: str,
        applied_at: str,
        minutes_total: int,
        minutes_restored: int,
        minutes_missing: int,
        result_json: str,
    ) -> None:
        connection.execute(
            "INSERT INTO report_restorations "
            "(restoration_id, gateway_id, start_minute, end_minute, bad_revision, "
            " status, created_at, applied_at, minutes_total, minutes_restored, "
            " minutes_missing, result_json) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (
                restoration_id,
                gateway_id,
                start_minute,
                end_minute,
                bad_revision,
                status,
                created_at,
                applied_at,
                minutes_total,
                minutes_restored,
                minutes_missing,
                result_json,
            ),
        )

    @staticmethod
    def _row_to_restoration(row: sqlite3.Row) -> dict:
        return {
            "restoration_id": row["restoration_id"],
            "gateway_id": row["gateway_id"],
            "start_minute": row["start_minute"],
            "end_minute": row["end_minute"],
            "bad_revision": row["bad_revision"],
            "status": row["status"],
            "created_at": row["created_at"],
            "applied_at": row["applied_at"],
            "minutes_total": row["minutes_total"],
            "minutes_restored": row["minutes_restored"],
            "minutes_missing": row["minutes_missing"],
            "result": json.loads(row["result_json"]),
        }

    def list_restorations(self, limit: int = 100) -> list[dict]:
        with self._connection() as connection:
            rows = connection.execute(
                "SELECT * FROM report_restorations ORDER BY applied_at DESC, "
                "restoration_id DESC LIMIT ?",
                (limit,),
            ).fetchall()
        return [self._row_to_restoration(row) for row in rows]

    def get_restoration(self, restoration_id: str) -> dict | None:
        with self._connection() as connection:
            row = connection.execute(
                "SELECT * FROM report_restorations WHERE restoration_id = ?",
                (restoration_id,),
            ).fetchone()
        return self._row_to_restoration(row) if row is not None else None

    def fetch_reports(
        self,
        minutes: Sequence[int],
        gateway_ids: Sequence[str],
        connection: sqlite3.Connection | None = None,
    ) -> list[ReportRecord]:
        if not minutes or not gateway_ids:
            return []
        minute_placeholders = ",".join("?" for _ in minutes)
        gateway_placeholders = ",".join("?" for _ in gateway_ids)
        sql = (
            "SELECT gateway_id, minute_start, revision, request_count, error_count, received_at "
            f"FROM reports WHERE minute_start IN ({minute_placeholders}) "
            f"AND gateway_id IN ({gateway_placeholders})"
        )
        params = [*minutes, *gateway_ids]
        if connection is None:
            with self._connection() as conn:
                rows = conn.execute(sql, params).fetchall()
        else:
            rows = connection.execute(sql, params).fetchall()
        return [
            ReportRecord(
                gateway_id=row["gateway_id"],
                minute_start=row["minute_start"],
                revision=row["revision"],
                request_count=row["request_count"],
                error_count=row["error_count"],
                received_at=from_iso(row["received_at"]),
            )
            for row in rows
        ]

    def prune_reports(self, older_than_minute_start: int) -> int:
        """Delete effective rows and every history version older than cutoff.

        Retention is anchored to the minute bucket (the original rule), so
        each version is cleaned under the same retention policy as the
        report it belonged to.
        """

        with self._connection() as connection:
            cursor = connection.execute(
                "DELETE FROM reports WHERE minute_start < ?", (older_than_minute_start,)
            )
            deleted_reports = cursor.rowcount
            cursor = connection.execute(
                "DELETE FROM report_versions WHERE minute_start < ?",
                (older_than_minute_start,),
            )
            return deleted_reports + cursor.rowcount

    # -- clearances -------------------------------------------------------
    @staticmethod
    def _row_to_clearance(row: sqlite3.Row) -> dict:
        return {
            "release_id": row["release_id"],
            "credential": row["credential"],
            "issued_at": row["issued_at"],
            "window_start": row["window_start"],
            "window_end": row["window_end"],
            "window_minutes": row["window_minutes"],
            "total_requests": row["total_requests"],
            "total_errors": row["total_errors"],
            "error_ratio": row["error_ratio"],
            "max_error_ratio": row["max_error_ratio"],
            "gateway_ids": json.loads(row["gateway_ids"]),
            "revisions": json.loads(row["revisions"]),
        }

    @staticmethod
    def clearance_from_data(data: ClearanceData) -> dict:
        return {
            "release_id": data.release_id,
            "credential": data.credential,
            "issued_at": data.issued_at,
            "window_start": data.window_start,
            "window_end": data.window_end,
            "window_minutes": data.window_minutes,
            "total_requests": data.total_requests,
            "total_errors": data.total_errors,
            "error_ratio": data.error_ratio,
            "max_error_ratio": data.max_error_ratio,
            "gateway_ids": list(data.gateway_ids),
            "revisions": data.revisions,
        }

    def get_clearance(
        self, release_id: str, connection: sqlite3.Connection | None = None
    ) -> dict | None:
        if connection is None:
            with self._connection() as conn:
                return self.get_clearance(release_id, conn)
        row = connection.execute(
            "SELECT * FROM clearances WHERE release_id = ?", (release_id,)
        ).fetchone()
        return self._row_to_clearance(row) if row is not None else None

    def insert_clearance(self, data: ClearanceData, connection: sqlite3.Connection) -> None:
        connection.execute(
            "INSERT INTO clearances "
            "(release_id, credential, issued_at, window_start, window_end, "
            "window_minutes, total_requests, total_errors, error_ratio, "
            "max_error_ratio, gateway_ids, revisions) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (
                data.release_id,
                data.credential,
                data.issued_at,
                data.window_start,
                data.window_end,
                data.window_minutes,
                data.total_requests,
                data.total_errors,
                data.error_ratio,
                data.max_error_ratio,
                json.dumps(list(data.gateway_ids)),
                json.dumps(data.revisions, sort_keys=True),
            ),
        )

    def health(self) -> bool:
        try:
            with self._connection() as connection:
                connection.execute("SELECT 1").fetchone()
            return True
        except sqlite3.Error:
            return False
