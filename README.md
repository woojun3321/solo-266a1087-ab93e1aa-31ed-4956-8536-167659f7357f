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
app/domain.py    minute windows, revisions, evaluation rules
app/db.py        SQLite schema, atomic report/clearance writes, signing key
app/service.py   waiting, atomic first-grant, credential signing
app/api.py       HTTP schemas and endpoints
app/main.py      app factory and /healthz
tests/           domain, service and API tests (incl. concurrency/restart)
examples/        runnable end-to-end demo
```
