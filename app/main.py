"""Application factory and process entrypoint."""

from __future__ import annotations

from contextlib import asynccontextmanager
from typing import AsyncIterator

from fastapi import FastAPI, Response, status

from . import __version__
from .api import HealthOut, router
from .config import Settings, load_settings
from .db import Database
from .service import ClearanceService


def create_app(
    settings: Settings | None = None,
    *,
    database: Database | None = None,
    service: ClearanceService | None = None,
) -> FastAPI:
    resolved = settings or load_settings()

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        if service is None:
            db = database or Database(
                resolved.database_path, resolved.sqlite_busy_timeout_ms
            )
            db.initialize()
            app.state.db = db
            app.state.service = ClearanceService(resolved, db)
        else:
            app.state.db = service.db
            app.state.service = service
        app.state.settings = resolved
        yield

    app = FastAPI(
        title="Release Clearance Service",
        version=__version__,
        summary=(
            "Collects minute-level request/5xx reports from two gateways and "
            "issues release clearance credentials once the last five complete "
            "minutes are complete and healthy."
        ),
        lifespan=lifespan,
    )
    app.include_router(router)

    @app.get("/healthz", response_model=HealthOut, tags=["ops"])
    def healthz(response: Response) -> HealthOut:
        db = getattr(app.state, "db", None)
        healthy = db is not None and db.health()
        if not healthy:
            response.status_code = status.HTTP_503_SERVICE_UNAVAILABLE
        return HealthOut(status="ok" if healthy else "unavailable")

    return app


app = create_app()

