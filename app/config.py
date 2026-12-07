"""Environment-backed configuration for the release clearance service."""

from __future__ import annotations

import os
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from typing import Mapping


class ConfigurationError(ValueError):
    """Raised when the service configuration is invalid."""


def _parse_ratio(raw: str) -> Decimal:
    value = raw.strip()
    try:
        ratio = Decimal(value[:-1]) / Decimal(100) if value.endswith("%") else Decimal(value)
    except InvalidOperation as exc:
        raise ConfigurationError(f"invalid MAX_ERROR_RATIO value: {raw!r}") from exc
    if not ratio.is_finite() or ratio < 0 or ratio > 1:
        raise ConfigurationError(
            f"MAX_ERROR_RATIO must be between 0 and 1 (or 0%..100%), got {raw!r}"
        )
    return ratio


def _parse_gateway_ids(raw: str) -> tuple[str, ...]:
    gateways = tuple(part.strip() for part in raw.split(",") if part.strip())
    if len(gateways) != 2:
        raise ConfigurationError(
            "GATEWAY_IDS must list exactly two gateway identifiers "
            f"(comma separated), got {list(gateways)!r}"
        )
    if len(set(gateways)) != 2:
        raise ConfigurationError(f"GATEWAY_IDS must be unique, got {list(gateways)!r}")
    return gateways


def _env_float(env: Mapping[str, str], name: str, default: float) -> float:
    raw = env.get(name)
    if raw is None or not raw.strip():
        return default
    try:
        return float(raw)
    except ValueError as exc:
        raise ConfigurationError(f"{name} must be a number, got {raw!r}") from exc


@dataclass(frozen=True)
class Settings:
    database_path: str = "data/clearance.db"
    gateway_ids: tuple[str, ...] = ("gateway-a", "gateway-b")
    # The business rule is the five most recent complete minutes.
    window_minutes: int = 5
    # Combined 5xx ratio across both gateways must be <= this value.
    max_error_ratio: Decimal = Decimal("0.05")
    # Hard upper bound for any CI-provided wait request.
    max_wait_seconds: float = 90.0
    poll_interval_seconds: float = 0.5
    report_retention_hours: float = 24.0
    sqlite_busy_timeout_ms: int = 5000

    def __post_init__(self) -> None:
        if len(self.gateway_ids) != 2 or len(set(self.gateway_ids)) != 2:
            raise ConfigurationError("gateway_ids must contain exactly two unique identifiers")
        if any(not gw for gw in self.gateway_ids):
            raise ConfigurationError("gateway_ids must not be empty")
        if not 1 <= self.window_minutes <= 60:
            raise ConfigurationError("window_minutes must be between 1 and 60")
        if not (Decimal(0) <= self.max_error_ratio <= Decimal(1)):
            raise ConfigurationError("max_error_ratio must be between 0 and 1")
        if self.max_wait_seconds < 0:
            raise ConfigurationError("max_wait_seconds must be >= 0")
        if self.poll_interval_seconds <= 0:
            raise ConfigurationError("poll_interval_seconds must be > 0")
        if self.report_retention_hours < self.window_minutes / 60.0:
            raise ConfigurationError("report_retention_hours must cover at least the evaluation window")
        if self.sqlite_busy_timeout_ms < 0:
            raise ConfigurationError("sqlite_busy_timeout_ms must be >= 0")


def load_settings(env: Mapping[str, str] | None = None) -> Settings:
    """Build settings from environment variables.

    Recognised variables: CLEARANCE_DB_PATH, GATEWAY_IDS, WINDOW_MINUTES,
    MAX_ERROR_RATIO, MAX_WAIT_SECONDS, POLL_INTERVAL_SECONDS,
    REPORT_RETENTION_HOURS, SQLITE_BUSY_TIMEOUT_MS.
    """

    source = os.environ if env is None else env
    default = Settings()
    try:
        window_minutes = int(source.get("WINDOW_MINUTES", default.window_minutes))
        busy_timeout_ms = int(
            source.get("SQLITE_BUSY_TIMEOUT_MS", default.sqlite_busy_timeout_ms)
        )
    except ValueError as exc:
        raise ConfigurationError(f"integer environment value is invalid: {exc}") from exc

    ratio_raw = source.get("MAX_ERROR_RATIO")
    return Settings(
        database_path=source.get("CLEARANCE_DB_PATH", default.database_path),
        gateway_ids=_parse_gateway_ids(source.get("GATEWAY_IDS", ",".join(default.gateway_ids))),
        window_minutes=window_minutes,
        max_error_ratio=_parse_ratio(ratio_raw) if ratio_raw else default.max_error_ratio,
        max_wait_seconds=_env_float(source, "MAX_WAIT_SECONDS", default.max_wait_seconds),
        poll_interval_seconds=_env_float(
            source, "POLL_INTERVAL_SECONDS", default.poll_interval_seconds
        ),
        report_retention_hours=_env_float(
            source, "REPORT_RETENTION_HOURS", default.report_retention_hours
        ),
        sqlite_busy_timeout_ms=busy_timeout_ms,
    )
