#!/usr/bin/env python3
"""Runnable end-to-end example against a live clearance service.

Usage:
    python examples/e2e_demo.py [BASE_URL]

Defaults to http://127.0.0.1:8000, matching `docker compose up`.
The script reports the last five complete minutes for both gateways, applies
for a clearance, replays the application, looks the release up and verifies
the credential. It prints each HTTP exchange so the payloads are visible.
"""

from __future__ import annotations

import json
import sys
import urllib.error
import urllib.request
from datetime import datetime, timedelta, timezone

BASE_URL = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:8000"
RELEASE_ID = "demo-release-2026-12-06"
GATEWAYS = ("gateway-a", "gateway-b")


def call(method: str, path: str, body: dict | None = None) -> tuple[int, dict]:
    data = json.dumps(body).encode() if body is not None else None
    request = urllib.request.Request(
        f"{BASE_URL}{path}",
        data=data,
        method=method,
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(request) as response:
            return response.status, json.loads(response.read())
    except urllib.error.HTTPError as exc:
        return exc.code, json.loads(exc.read())


def minute_str(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:00Z")


def main() -> int:
    current = datetime.now(timezone.utc).replace(second=0, microsecond=0)
    window = [current - timedelta(minutes=offset) for offset in range(5, 0, -1)]

    print(f"# service: {BASE_URL}")
    status, health = call("GET", "/healthz")
    print(f"GET /healthz -> {status} {health}")
    if status != 200:
        print("Service is not healthy; start it with `docker compose up --build`.")
        return 1

    # Negative example: no reports have been submitted, so a zero-wait
    # application is deferred. (Do this before seeding the window, since
    # reports are keyed by gateway+minute and shared across releases.)
    status, body = call(
        "POST", "/api/v1/clearances", {"release_id": "demo-no-reports", "wait_seconds": 0}
    )
    print(
        f"POST /api/v1/clearances (no data) -> {status} "
        f"outcome={body['outcome']} reason={body['reason']}"
    )

    for gateway in GATEWAYS:
        for dt in window:
            status, body = call(
                "POST",
                "/api/v1/reports",
                {
                    "gateway_id": gateway,
                    "minute": minute_str(dt),
                    "revision": 1,
                    "requests": 1000,
                    "errors5xx": 10,
                },
            )
            print(
                f"POST /api/v1/reports {gateway} {minute_str(dt)} -> {status} "
                f"accepted={body.get('accepted')} stored_revision={body.get('stored_revision')}"
            )

    status, body = call(
        "POST", "/api/v1/clearances", {"release_id": RELEASE_ID, "wait_seconds": 30}
    )
    print(f"\nPOST /api/v1/clearances -> {status}")
    print(json.dumps(body, indent=2))

    status, body = call("POST", "/api/v1/clearances", {"release_id": RELEASE_ID})
    print(f"\nPOST /api/v1/clearances (replay) -> {status} outcome={body['outcome']}")

    status, body = call("GET", f"/api/v1/clearances/{RELEASE_ID}")
    print(f"GET /api/v1/clearances/{RELEASE_ID} -> {status} granted={body['granted']}")

    credential = body.get("credential")
    if credential:
        status, body = call(
            "POST",
            "/api/v1/credentials/verify",
            {"release_id": RELEASE_ID, "credential": credential},
        )
        print(f"POST /api/v1/credentials/verify -> {status} valid={body['valid']}")

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
