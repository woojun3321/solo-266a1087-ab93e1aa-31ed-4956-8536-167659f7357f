"""SQLite persistence for reports, clearances and service metadata."""

from __future__ import annotations

import json
import os
import sqlite3
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Iterator, Sequence

from .domain import ReportRecord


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
    ) -> tuple[bool, int]:
        """Book a report if ``revision`` is strictly newer than what is stored.

        Returns ``(accepted, stored_revision)``. Equal/older revisions are
        ignored, keeping retries idempotent.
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
            return True, revision
        if revision > row["revision"]:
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
            return True, revision
        return False, row["revision"]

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
        with self._connection() as connection:
            cursor = connection.execute(
                "DELETE FROM reports WHERE minute_start < ?", (older_than_minute_start,)
            )
            return cursor.rowcount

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
