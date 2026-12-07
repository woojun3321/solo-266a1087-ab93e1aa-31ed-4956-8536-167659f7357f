#!/usr/bin/env python3
"""Runnable end-to-end example: wrong-revision recovery with the restore API.

Scenario (the "gateway upgrade reported wrong request volume" incident)
-----------------------------------------------------------------------
1. A release credential is issued on the live five-minute window and verified
   (already-issued credentials and their basis must keep working).
2. Gateway ``gateway-a`` has good revision 1 history over a 10-minute segment
   4 hours ago (inside the 24h retention), then the upgraded gateway books
   the wrong version as revision 2 with inflated counts.
3. While the restore is being applied atomically, the *other* gateway
   (``gateway-b``) keeps reporting its own catch-up data concurrently.
4. ``POST /api/v1/reports/restore`` excludes revision 2 over the inclusive
   UTC minute range; every minute falls back to its highest booked,
   non-excluded revision (1).
5. Late/retransmitted wrong revision 2 reports are refused afterwards.
6. Version history, restoration records and the original credential remain
   queryable.

Usage:
    python examples/restore_demo.py [BASE_URL]

Defaults to http://127.0.0.1:8000, matching ``docker compose up``.
Only the Python standard library is required.
"""

from __future__ import annotations

import json
import sys
import urllib.error
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone

BASE_URL = sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:8000"
BASIS_RELEASE = "restore-demo-basis"
TARGET_GATEWAY = "gateway-a"
OTHER_GATEWAY = "gateway-b"
BAD_REVISION = 2
GOOD_REVISION = 1

checks: list[tuple[str, bool, str]] = []


def check(name: str, ok: bool, detail: str = "") -> None:
    checks.append((name, ok, detail))
    print(f"[{'PASS' if ok else 'FAIL'}] {name}" + (f" -- {detail}" if detail else ""))


def call(method: str, path: str, body: dict | None = None,
         params: dict | str | None = None) -> tuple[int, dict]:
    url = f"{BASE_URL}{path}"
    if params:
        query = params if isinstance(params, str) else urllib.parse.urlencode(params)
        url = f"{url}?{query}"
    data = json.dumps(body).encode() if body is not None else None
    request = urllib.request.Request(
        url, data=data, method=method,
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(request, timeout=30) as response:
            raw = response.read()
            return response.status, json.loads(raw) if raw else {}
    except urllib.error.HTTPError as exc:
        raw = exc.read()
        try:
            return exc.code, json.loads(raw) if raw else {}
        except json.JSONDecodeError:
            return exc.code, {"raw": raw.decode(errors="replace")}


def minute_str(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:00Z")


def post_report(gateway: str, minute: datetime, revision: int,
                requests: int, errors: int) -> tuple[int, dict]:
    return call(
        "POST", "/api/v1/reports",
        {
            "gateway_id": gateway,
            "minute": minute_str(minute),
            "revision": revision,
            "requests": requests,
            "errors5xx": errors,
        },
    )


def range_view(gateway: str, start: datetime, end: datetime) -> dict:
    status, body = call(
        "GET", "/api/v1/reports",
        params={"gateway_id": gateway,
                "start_minute": minute_str(start),
                "end_minute": minute_str(end)},
    )
    if status != 200:
        raise RuntimeError(f"range view failed: {status} {body}")
    return body


def main() -> int:
    print(f"# restore demo against {BASE_URL}")
    status, health = call("GET", "/healthz")
    print(f"GET /healthz -> {status} {health}")
    if status != 200 or health.get("status") != "ok":
        print("Service is not healthy; start it with `docker compose up --build -d`.")
        return 1

    now = datetime.now(timezone.utc).replace(second=0, microsecond=0)

    # -- 0. A credential issued before the incident stays valid -------------
    live_slots = [now - timedelta(minutes=offset) for offset in range(5, 0, -1)]
    for gateway in ("gateway-a", "gateway-b"):
        for minute in live_slots:
            post_report(gateway, minute, GOOD_REVISION, requests=1000, errors=10)
    status, grant = call(
        "POST", "/api/v1/clearances",
        {"release_id": BASIS_RELEASE, "wait_seconds": 30},
    )
    credential = grant.get("credential")
    check(
        "pre-incident clearance issued/replayed",
        status in (200, 201) and bool(credential),
        f"status={status} outcome={grant.get('outcome')}",
    )
    status, verify = call(
        "POST", "/api/v1/credentials/verify",
        {"release_id": BASIS_RELEASE, "credential": credential or ""},
    )
    check("original credential verifies", status == 200 and verify.get("valid") is True)

    # -- 1. Build the incident segment inside retention (4h..4h10m ago) ----
    start = now - timedelta(minutes=250)
    end = now - timedelta(minutes=241)
    segment = [start + timedelta(minutes=i) for i in range(10)]
    print(f"\n# incident segment {minute_str(start)} .. {minute_str(end)} "
          f"({len(segment)} inclusive minutes, gateway={TARGET_GATEWAY})")

    pre_view = range_view(TARGET_GATEWAY, start, end)
    already_restored = (
        pre_view["reported_count"] == len(segment)
        and all(item["revision"] == GOOD_REVISION for item in pre_view["items"])
    )
    if already_restored:
        # Re-running the demo against a database where this scenario already
        # ran: the bad revision is excluded, so re-seeding it is refused and
        # the restore below is a convergent re-apply.
        print("segment already holds the restored good revision; "
              "skipping seeding and re-applying the restore")
        check("pre-existing post-restore segment detected", True,
              "demo is re-runnable on the same volume")
    else:
        for minute in segment:
            status, body = post_report(TARGET_GATEWAY, minute, GOOD_REVISION, 1000, 10)
            if status != 202 or not body.get("accepted"):
                print(f"  good seed {minute_str(minute)} -> {status} {body}")
        print(f"booked good revision {GOOD_REVISION} for all {len(segment)} minutes")

        # The upgraded gateway now reports the wrong version as revision 2.
        for minute in segment:
            status, body = post_report(TARGET_GATEWAY, minute, BAD_REVISION, 50000, 40000)
            if status != 202 or not body.get("accepted"):
                print(f"  bad seed {minute_str(minute)} -> {status} {body}")
        print(f"booked wrong revision {BAD_REVISION} (inflated counts) for all minutes")

        before = range_view(TARGET_GATEWAY, start, end)
        check(
            "before restore the wrong revision is served",
            before["reported_count"] == len(segment)
            and all(item["revision"] == BAD_REVISION for item in before["items"]),
            f"revisions={sorted({i['revision'] for i in before['items']})}",
        )
        print("before restore sample:", json.dumps(before["items"][0], ensure_ascii=False))

    # -- 2. Restore atomically while the other gateway catches up -----------
    print("\n# running restore concurrently with gateway-b catch-up reports")
    with ThreadPoolExecutor(max_workers=12) as pool:
        restore_future = pool.submit(
            call,
            "POST", "/api/v1/reports/restore",
            {
                "gateway_id": TARGET_GATEWAY,
                "start_minute": minute_str(start),
                "end_minute": minute_str(end),
                "bad_revision": BAD_REVISION,
            },
        )
        catch_futures = [
            pool.submit(post_report, OTHER_GATEWAY, minute, GOOD_REVISION, 800, 5)
            for minute in segment
        ]
        restore_status, restore_body = restore_future.result()
        catch_results = [future.result() for future in catch_futures]

    print(f"POST /api/v1/reports/restore -> {restore_status}")
    print(json.dumps(restore_body, indent=2, ensure_ascii=False)[:2400])
    check(
        "restore applied to the whole segment",
        restore_status == 200
        and restore_body.get("status") == "applied"
        and restore_body.get("restored_count") == len(segment)
        and restore_body.get("missing_count") == 0
        and all(item["revision"] == GOOD_REVISION for item in restore_body.get("items", [])),
        f"restored={restore_body.get('restored_count')} "
        f"missing={restore_body.get('missing_count')} id={restore_body.get('restoration_id')}",
    )
    restoration_id = restore_body.get("restoration_id", "")

    catch_ok = all(
        status == 202 and body.get("stored_revision") == GOOD_REVISION
        for status, body in catch_results
    )
    accepted_count = sum(1 for status, body in catch_results if body.get("accepted"))
    check(
        "the other gateway kept reporting during restore",
        catch_ok,
        f"{accepted_count}/{len(catch_results)} catch-up reports accepted",
    )

    # -- 3. Verify the served reports after the switch ---------------------
    after = range_view(TARGET_GATEWAY, start, end)
    check(
        "after restore the highest non-excluded revision (1) is served",
        after["reported_count"] == len(segment)
        and all(
            item["revision"] == GOOD_REVISION
            and item["requests"] == 1000
            and item["errors5xx"] == 10
            for item in after["items"]
        ),
        f"sample={after['items'][0]}",
    )

    other_view = range_view(OTHER_GATEWAY, start, end)
    check(
        "other gateway catch-up reports are present and untouched by restore",
        other_view["reported_count"] == len(segment)
        and all(item["revision"] == GOOD_REVISION and item["requests"] == 800
                for item in other_view["items"]),
    )

    # CI-style snapshot sanity: the range endpoint is one atomic read.
    snapshots = [range_view(TARGET_GATEWAY, start, end) for _ in range(5)]
    check(
        "repeated CI reads all see the post-restore segment",
        all({item["revision"] for item in snap["items"]} == {GOOD_REVISION}
            for snap in snapshots),
    )

    # -- 4. Audit: version history with exclusion flags ---------------------
    audit_status, audit = call(
        "GET", "/api/v1/reports/versions",
        params={"gateway_id": TARGET_GATEWAY, "minute": minute_str(segment[2])},
    )
    versions = {v["revision"]: v for v in audit.get("versions", [])}
    bad_exclusion_id = versions.get(BAD_REVISION, {}).get("exclusion_id")
    check(
        "version history keeps both revisions and marks the bad one excluded",
        audit_status == 200
        and set(versions) == {GOOD_REVISION, BAD_REVISION}
        and versions[GOOD_REVISION]["excluded"] is False
        and versions[BAD_REVISION]["excluded"] is True
        and bool(bad_exclusion_id),
        json.dumps(audit, ensure_ascii=False),
    )

    list_status, restorations = call("GET", "/api/v1/restorations")
    check(
        "restoration history is queryable",
        list_status == 200 and any(r["restoration_id"] == restoration_id for r in restorations),
        f"{len(restorations)} restoration(s) on record",
    )
    detail_status, detail = call("GET", f"/api/v1/restorations/{restoration_id}")
    check(
        "restoration detail contains every minute",
        detail_status == 200 and len(detail.get("result", [])) == len(segment),
    )

    # -- 5. Late / retransmitted wrong versions are refused ----------------
    late_status, late_body = post_report(
        TARGET_GATEWAY, segment[0], BAD_REVISION, requests=777, errors=777
    )
    check(
        "late wrong-version report is refused",
        late_status == 202
        and late_body.get("accepted") is False
        and late_body.get("reason") == "excluded_wrong_revision"
        and late_body.get("stored_revision") == GOOD_REVISION,
        json.dumps(late_body, ensure_ascii=False),
    )
    retrans_status, retrans_body = post_report(
        TARGET_GATEWAY, segment[0], BAD_REVISION, 50000, 40000
    )
    check(
        "retransmitted wrong version is refused",
        retrans_status == 202
        and retrans_body.get("accepted") is False
        and retrans_body.get("reason") == "excluded_wrong_revision",
    )
    good_retrans_status, good_retrans = post_report(
        TARGET_GATEWAY, segment[0], GOOD_REVISION, 1000, 10
    )
    check(
        "retransmitted good version stays idempotent",
        good_retrans_status == 202
        and good_retrans.get("accepted") is False
        and good_retrans.get("reason") == "duplicate_version",
    )

    # The refusal did not change the served report.
    final_view = range_view(TARGET_GATEWAY, segment[0], segment[0])
    check(
        "served report unchanged after refused bad retransmissions",
        final_view["items"][0]["revision"] == GOOD_REVISION
        and final_view["items"][0]["requests"] == 1000,
    )

    # -- 6. Original credential and basis still queryable ------------------
    lookup_status, lookup = call("GET", f"/api/v1/clearances/{BASIS_RELEASE}")
    check(
        "pre-incident clearance still returned with its original credential",
        lookup_status == 200 and lookup.get("credential") == credential,
    )
    verify_status, verify_after = call(
        "POST", "/api/v1/credentials/verify",
        {"release_id": BASIS_RELEASE, "credential": credential or ""},
    )
    check(
        "original credential still verifies after restore",
        verify_status == 200 and verify_after.get("valid") is True,
    )

    # -- summary ------------------------------------------------------------
    passed = sum(1 for _, ok, _ in checks if ok)
    print(f"\n# {passed}/{len(checks)} checks passed")
    if passed != len(checks):
        print("Failed checks:")
        for name, ok, detail in checks:
            if not ok:
                print(f"  - {name}: {detail}")
        return 1
    print("Restore scenario completed successfully.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
