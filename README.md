# Release Clearance Service

FastAPI + SQLite service that gates releases: two gateways report per-minute
request and 5xx counts, and CI can only get a release credential once the last
**five complete minutes** are fully reported, contain traffic, and the
**combined** 5xx ratio across both gateways is within the configured limit.

## Rules implemented

- **Window** — on every application the service fixes the five most recent
  *complete* minutes (the current, partial minute is never counted). Late
  reports fill those same slots; waiting cannot slide the window.
- **Completeness** — every `(gateway, minute)` pair in the window must have a
  report, otherwise the application is refused (`missing_reports`).
- **Traffic** — the window must contain at least one request overall
  (`no_requests`).
- **Error budget** — `sum(5xx) / sum(requests)` across **both gateways**
  (aggregate, not per-gateway) must not exceed `MAX_ERROR_RATIO`
  (`error_ratio_exceeded`). Equality passes.
- **Revisions** — reports carry a monotonic `revision`; for each
  `(gateway, minute)` only a strictly higher revision replaces the stored one.
  The credential records exactly the highest revision per gateway/minute
  (sampled inside the same transaction that writes the credential).
- **Waiting** — `wait_seconds` lets CI wait for late reports. A zero wait
  returns immediately with `deferred`; the wait is capped at `MAX_WAIT_SECONDS`
  and ends as `timeout` when the budget is exhausted.
- **Idempotency** — one clearance per `release_id`, first grant wins atomically
  (SQLite `BEGIN IMMEDIATE`), including concurrent applications and multiple
  processes. Retries/replays receive the original credential (`outcome:
  existing`).
- **Persistence** — clearances (credential, window, totals and revisions) live
  in SQLite and are queryable by release id after a restart. The HMAC signing
  key is also stored, so credentials issued before a restart still verify.
- **Credential** — `rc1_<HMAC-SHA256(release_id|issued_at)>`; verify with
  `POST /api/v1/credentials/verify`.
- **Version history** — every *booked* report revision is appended to
  `report_versions` in original booking order; the legacy `reports` table is
  the materialised effective view. When the upgraded code first opens an
  old database, the reports already present there are backfilled into the
  history as its starting point. Every history version is pruned with the
  same minute-bucket retention rule as before.
- **Wrong-version restoration** — `POST /api/v1/reports/restore` takes one
  gateway, an inclusive UTC start/end minute inside the retention window and
  the bad revision number. For each minute the service resolves the highest
  booked revision that no committed restoration excludes; a minute with no
  usable version is reported as `missing` (缺报). The whole range is
  materialised and the restoration record/exclusion policy committed in one
  `BEGIN IMMEDIATE` transaction: CI reads see either the entire pre-restore
  segment or the entire post-restore segment, and a write failure rolls back
  to the original reports. The effect and exclusions survive restart.
- **Bad-version refusal** — after a restoration, late-arriving or
  retransmitted reports carrying the excluded revision for a covered minute
  are refused on ingestion (`202 Accepted`, `accepted: false`,
  `reason: excluded_wrong_revision`); retransmissions of already-booked good
  versions stay idempotent (`duplicate_version`), and normal higher-revision
  reports keep following the original booking order. Restoration is scoped to
  the named gateway/range, so the other gateway keeps reporting normally.

## Run with Docker Compose

```bash
docker compose up --build -d
# API docs:   http://localhost:8000/docs
# health:     http://localhost:8000/healthz
```

The database lives in the `clearance-data` volume, so restarts keep decisions.

Configuration (environment variables, all optional):

| Variable | Default | Meaning |
|---|---|---|
| `CLEARANCE_DB_PATH` | `data/clearance.db` | SQLite file |
| `GATEWAY_IDS` | `gateway-a,gateway-b` | exactly two unique gateway ids |
| `WINDOW_MINUTES` | `5` | complete minutes evaluated |
| `MAX_ERROR_RATIO` | `0.05` | combined 5xx limit (`0.05` or `5%`) |
| `MAX_WAIT_SECONDS` | `90` | cap for `wait_seconds` |
| `POLL_INTERVAL_SECONDS` | `0.5` | re-check interval while waiting |
| `REPORT_RETENTION_HOURS` | `24` | prune reports older than this |
| `SQLITE_BUSY_TIMEOUT_MS` | `5000` | SQLite lock timeout |

## API examples

Submit a report for each gateway for each of the last five minutes. `minute`
must be an exact UTC minute boundary in the past:

```bash
curl -X POST http://localhost:8000/api/v1/reports \
  -H 'Content-Type: application/json' \
  -d '{"gateway_id":"gateway-a","minute":"2026-12-06T15:19:00Z","revision":1,"requests":1000,"errors5xx":10}'

curl -X POST http://localhost:8000/api/v1/reports \
  -H 'Content-Type: application/json' \
  -d '{"gateway_id":"gateway-b","minute":"2026-12-06T15:19:00Z","revision":1,"requests":1000,"errors5xx":10}'
```

Apply for clearance, optionally waiting for late reports:

```bash
curl -X POST http://localhost:8000/api/v1/clearances \
  -H 'Content-Type: application/json' \
  -d '{"release_id":"rel-2026-12-06.1","wait_seconds":30}'
```

Granted (`201`, or `200` on replay):

```json
{
  "granted": true,
  "outcome": "granted",
  "release_id": "rel-2026-12-06.1",
  "credential": "rc1_...",
  "window": {"start": "2026-12-06T15:19:00Z", "end": "2026-12-06T15:23:00Z", "minutes": 5},
  "total_requests": 10000,
  "total_errors": 100,
  "error_ratio": "0.01",
  "max_error_ratio": "0.05",
  "gateways": [
    {"gateway_id": "gateway-a", "revisions": {"2026-12-06T15:19:00Z": 1, "...": 1}},
    {"gateway_id": "gateway-b", "revisions": {"2026-12-06T15:19:00Z": 1, "...": 1}}
  ],
  "missing_reports": [],
  "reason": "ok",
  "detail": "all reports complete, requests observed and 5xx ratio within limit",
  "replayed": false
}
```

Refused (`409`) with `outcome` `deferred` (zero wait), `timeout` (wait
exhausted) or `denied` (no traffic / ratio exceeded), plus `reason` and
`missing_reports`.

Look up a decision (works after restart):

```bash
curl http://localhost:8000/api/v1/clearances/rel-2026-12-06.1
```

Verify a credential:

```bash
curl -X POST http://localhost:8000/api/v1/credentials/verify \
  -H 'Content-Type: application/json' \
  -d '{"release_id":"rel-2026-12-06.1","credential":"rc1_..."}'
# {"release_id":"rel-2026-12-06.1","valid":true}
```

## Restore reports after a bad gateway upgrade

When an upgraded gateway starts reporting wrong request volumes under a known
revision, the on-call operator restores one gateway's retained minute segment
by telling the service which revision is the wrong ("错版") one. The start and
end are exact UTC minute boundaries and **both ends are inclusive**; the whole
range must lie inside `REPORT_RETENTION_HOURS`.

```bash
curl -X POST http://localhost:8000/api/v1/reports/restore \
  -H 'Content-Type: application/json' \
  -d '{
    "gateway_id": "gateway-a",
    "start_minute": "2026-12-06T20:17:00Z",
    "end_minute":   "2026-12-06T20:26:00Z",
    "bad_revision": 2
  }'
```

`POST /api/v1/restore` is an alias with the same payload. The response is the
atomic result for every minute in the segment:

```json
{
  "restoration_id": "rst_f98e77a798204ecd",
  "status": "applied",
  "gateway_id": "gateway-a",
  "start": "2026-12-06T20:17:00Z",
  "end": "2026-12-06T20:26:00Z",
  "minutes": 10,
  "bad_revision": 2,
  "restored_count": 10,
  "missing_count": 0,
  "missing_minutes": [],
  "applied_at": "2026-12-07T00:28:37.106845+00:00",
  "items": [
    {"minute": "2026-12-06T20:17:00Z", "state": "restored",
     "revision": 1, "requests": 1000, "errors5xx": 10}
  ]
}
```

For each minute the service picks the **highest revision that is booked and
not excluded** (the restoration excludes exactly `bad_revision` over the
requested range, in addition to any earlier restoration). A minute whose
only versions are excluded (or that has no history at all) comes back as
`state: "missing"` and is listed in `missing_minutes`; its effective report
row is removed so clearance evaluation treats it as 缺报. The restore commits
the materialised rows, the restoration record and the exclusion policy in one
transaction — there is no visible half-restored segment, and a failed write
leaves the previous reports untouched.

Check what CI sees (one atomic read of the effective table):

```bash
curl 'http://localhost:8000/api/v1/reports?gateway_id=gateway-a&start_minute=2026-12-06T20:17:00Z&end_minute=2026-12-06T20:26:00Z'
```

Inspect the original version basis and its exclusion flags:

```bash
curl 'http://localhost:8000/api/v1/reports/versions?gateway_id=gateway-a&minute=2026-12-06T20:19:00Z'
curl http://localhost:8000/api/v1/restorations
curl http://localhost:8000/api/v1/restorations/rst_f98e77a798204ecd
```

After the restore, a late or retransmitted copy of the wrong revision is
refused (HTTP `202`, not booked):

```bash
curl -X POST http://localhost:8000/api/v1/reports \
  -H 'Content-Type: application/json' \
  -d '{"gateway_id":"gateway-a","minute":"2026-12-06T20:17:00Z","revision":2,"requests":1,"errors5xx":1}'
# {"accepted":false,"gateway_id":"gateway-a","minute":"2026-12-06T20:17:00Z",
#  "stored_revision":1,"reason":"excluded_wrong_revision"}
```

The restoration only touches the named gateway and range; `gateway-b` keeps
ingesting during the operation, and clearances/credentials are never
modified — an already-issued credential still verifies and its stored
revisions remain the original basis.

A complete runnable walkthrough (issue a credential first, seed the good and
wrong versions, restore concurrently with the other gateway's catch-up
reports, poll the restored view, inspect history and refuse a late bad copy)
is provided as a standard-library-only script:

```bash
python examples/restore_demo.py http://localhost:8000
# prints 17/17 checks passed and exits non-zero if any check fails
```

Full runnable walkthrough (reports, grant, replay, lookup, verify):

```bash
python examples/e2e_demo.py http://localhost:8000
```

## Local development

```bash
python3 -m pip install -r requirements-dev.txt
pytest -q
uvicorn app.main:app --reload
```

## Layout

```
app/config.py    environment settings and validation
app/domain.py    minute windows, revisions, evaluation rules, restoration resolution
app/db.py        SQLite schema, version ledger, atomic report/clearance/restore writes, signing key
app/service.py   waiting, atomic first-grant, credential signing, range restoration
app/api.py       HTTP schemas and endpoints (reports, restore, history, clearances, verify)
app/main.py      app factory and /healthz
tests/           domain, service, API and restoration tests (incl. concurrency/restart)
examples/        runnable end-to-end demos: e2e_demo.py and restore_demo.py
```
