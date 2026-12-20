"""Loopback-only management server. One process owns the queue and result journal."""
from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from datetime import datetime, timezone
import os
from pathlib import Path
import secrets
import tempfile
from typing import Literal
from uuid import uuid4

from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, ConfigDict, Field
from starlette.middleware.trustedhost import TrustedHostMiddleware

from speedthinking.jobs import JobService, digest, stage
from speedthinking.activity import log
from speedthinking.package import InvalidPackage
from speedthinking.store import valid_id
from speedthinking.cloud import CloudError, select_store
from speedthinking.verification import JobError
from .evidence import inspect
from .workspace import Workspace
from .health import Health
from .history import History

ROOT = Path(__file__).resolve().parents[2]
STATE = ROOT / ".st_dashboard"
DIST = ROOT / "dashboard/web/dist"


class Submission(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    build: str = Field(pattern=r"^[a-zA-Z0-9_-]{1,64}$")
    scope: Literal["trigger", "interval"]
    digest: str = Field(pattern=r"^[a-f0-9]{64}$")
    source: str = Field(pattern=r"^[a-f0-9]{64}$")
    assertion: str | None = None


def registry(folder, store, integration):
    apps, checks = integration.register(folder)
    metadata = dict(names=integration.names, checks=integration.checks, candidates=integration.candidates,
                    builds={name: digest(entry.root) for name, entry in apps.items()},
                    assertions={name: stage(entry, folder / ("policy-" + name)) for name, entry in checks.items()})
    return JobService(store, apps, checks, timeout=60), metadata


def create_app(store=None, state=STATE, integration=None):
    integration = integration or Workspace()
    store = store or select_store(os.environ.get("ST_SPOOL_DIR") or integration.spool)
    source = getattr(store, "source", "Local store")
    health = Health(integration, store)
    history = History(state / "runs.json")
    token = secrets.token_urlsafe(32)
    active, tasks = {}, set()
    latest = None
    inbox_failure = None

    @asynccontextmanager
    async def lifespan(app):
        log("dashboard_start", destination=health.target)
        with tempfile.TemporaryDirectory(prefix="st-builds-") as tmp:
            app.state.jobs, app.state.meta = registry(Path(tmp), store, integration)
            tasks.add(asyncio.create_task(health.monitor()))
            try:
                yield
            finally:
                for task in tasks:
                    task.cancel()
                await asyncio.gather(*tasks, return_exceptions=True)

    api = FastAPI(lifespan=lifespan, docs_url=None, redoc_url=None, openapi_url=None)
    api.add_middleware(TrustedHostMiddleware, allowed_hosts=["localhost", "127.0.0.1"])

    @api.exception_handler(RequestValidationError)
    async def bad_input(request, exc):
        return JSONResponse({"detail": "Invalid request"}, status_code=422)

    @api.exception_handler(CloudError)
    async def cloud_error(request, exc):
        return JSONResponse({"detail": str(exc)}, status_code=503)

    @api.middleware("http")
    async def local_only(request: Request, call_next):
        if request.method == "POST" and (
                request.headers.get("origin") != str(request.base_url).rstrip("/")
                or not secrets.compare_digest(request.headers.get("x-st-session", "").encode(), token.encode())):
            return JSONResponse({"detail": "Reload the local dashboard"}, status_code=403)
        response = await call_next(request)
        response.headers["Cache-Control"] = "no-store"
        response.headers["Content-Security-Policy"] = ("default-src 'self'; img-src 'self' data:; "
                                                       "style-src 'self' 'unsafe-inline'; frame-ancestors 'none'")
        return response

    @api.get("/api/workspace")
    async def workspace():
        return await health.snapshot()

    @api.get("/api/builds")
    async def builds():
        return dict(**api.state.meta, session=token)

    @api.get("/api/incidents")
    def inbox(limit: int = Query(30, ge=1, le=100), cursor: str | None = Query(None, max_length=80)):
        nonlocal latest, inbox_failure
        try:
            page = store.list_summaries(limit, cursor)
        except CloudError as exc:
            if inbox_failure != exc.reason:
                inbox_failure = exc.reason
                log("inbox_failed", reason=exc.reason)
            raise
        if inbox_failure:
            log("inbox_recovered")
            inbox_failure = None
        if not cursor and page["items"]:
            first = valid_id(page["items"][0]["incident"])
            if latest != first:
                latest = first
                log("inbox_latest", incident=first)
        for item in page["items"]:
            item["route"] = integration.route(item.get("route"))
        warning = "Some S3 recordings could not be verified. Check access or expiry." if page.get("degraded") else None
        return dict(**page, source=source, warning=warning or history.warning)

    @api.get("/api/incidents/{incident}")
    def detail(incident: str):
        try:
            return dict(inspect(store, valid_id(incident), integration), storage=source)
        except CloudError:
            raise
        except InvalidPackage as exc:
            raise HTTPException(422, "Incomplete recording · " + exc.code) from None
        except (ValueError, OSError):
            raise HTTPException(404, "Recording unavailable") from None

    @api.get("/api/incidents/{incident}/requests/{req}")
    def request_detail(incident: str, req: str):
        for row in detail(incident)["requests"]:
            if row["req"] == req:
                return row
        raise HTTPException(404, "Unknown request")

    @api.get("/api/incidents/{incident}/runs")
    async def runs(incident: str):
        return [row for row in [*active.values(), *history.rows] if row["incident"] == incident]

    @api.get("/api/runs/{job_id}")
    async def run_status(job_id: str):
        for row in [*active.values(), *history.rows]:
            if row["id"] == job_id:
                return row
        raise HTTPException(404, "Run unavailable")

    async def execute(row, profile, expected):
        def started():
            log("replay_started", incident=row["incident"])
            row["state"] = "running"

        try:
            result = await api.state.jobs.run(row["incident"], row["build"], scope=row["scope"],
                                              profile=profile, expected=expected, on_start=started)
            if (result.archive_sha256, result.source_sha256, result.assertion_sha256) != expected:
                raise JobError("staged evidence changed")
            row.update(state="completed", result=result.model_dump())
        except CloudError as exc:
            row.update(state="failed", error=str(exc))
        except InvalidPackage:
            row.update(state="failed", error="Recording integrity check failed")
        except Exception as exc:
            message = str(exc) if isinstance(exc, JobError) and str(exc) in (
                "Finch unavailable", "worker timeout", "invalid worker response",
                "container cleanup timed out", "staged evidence changed") else "Worker failed. Check Finch and the replay image."
            row.update(state="failed", error=message)
        finally:
            active.pop(row["id"], None)
            if row["state"] in ("failed", "completed"):
                log("replay_finished", incident=row["incident"], state=row["state"],
                    verdict=row.get("result", {}).get("report", {}).get("verdict"))
                history.append(row)

    @api.post("/api/incidents/{incident}/runs", status_code=202)
    async def submit(incident: str, body: Submission):
        info = await asyncio.to_thread(detail, incident)
        verify = body.build in integration.candidates
        profile = info["profile"] if verify else None
        if (body.build not in api.state.meta["builds"]
                or verify and (not profile or body.scope != "trigger")
                or not verify and body.build != info["original"]
                or body.scope == "interval" and info["interval_error"]):
            raise HTTPException(422, "Unsupported build or scope")
        meta = api.state.meta
        expected = info["digest"], meta["builds"][body.build], meta["assertions"].get(profile)
        if expected != (body.digest, body.source, body.assertion):
            raise HTTPException(409, "Recording or build changed. Reload before running.")
        for row in active.values():
            if (row["incident"], row["build"], row["scope"], row["digest"]) == (
                    incident, body.build, body.scope, body.digest):
                return row
        if len(active) >= 2:
            raise HTTPException(429, "Both worker slots are busy. Try again shortly.")
        row = dict(id=uuid4().hex, incident=incident, build=body.build, scope=body.scope, storage=source,
                   digest=body.digest, created=datetime.now(timezone.utc).isoformat(), state="queued")
        active[row["id"]] = row
        task = asyncio.create_task(execute(row, profile, expected))
        tasks.add(task)
        task.add_done_callback(tasks.discard)
        return row

    if DIST.is_dir():
        api.mount("/", StaticFiles(directory=DIST, html=True))
    return api
