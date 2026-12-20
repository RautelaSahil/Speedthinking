"""Local demo entry point. UI traffic stays outside the instrumented ASGI app."""
from __future__ import annotations

import os
from pathlib import Path
import secrets
import sqlite3
import time
from contextlib import closing
from dataclasses import replace

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, FileResponse, Response
from fastapi.staticfiles import StaticFiles
from starlette.middleware.trustedhost import TrustedHostMiddleware

from demo_app.main import app as shop, DELIVERY_URL
from speedthinking import activity
from demo_app.seed import seed_database
from speedthinking import configure
from speedthinking.adapters.cache import TTLCache
from speedthinking.config import STConfig
from speedthinking.controller import IncidentController
from speedthinking.runtime import get_mode, get_sink, issue_demo_token

ROOT = Path(__file__).resolve().parent
WORKSPACE = ROOT.parents[1]
STATE = WORKSPACE / ".st_dashboard"
DEMO_TTL = 2 * 60 * 60


class ShopCache(TTLCache):
    """Keep the demo's stock warm without changing the recorded application calls."""
    def set(self, key, value, ttl_s):
        super().set(key, value, DEMO_TTL if key.startswith("stock:") and ttl_s > 0 else ttl_s)


def demo_config():
    cfg = STConfig.from_env()
    return replace(cfg, mode="record",
                   pre_window_s=cfg.pre_window_s if os.getenv("ST_PRE_WINDOW_S") else 300,
                   post_window_s=cfg.post_window_s if os.getenv("ST_POST_WINDOW_S") else 20,
                   spool_dir=os.environ.get("ST_SPOOL_DIR") or str(WORKSPACE / "st_spool"))


ui = FastAPI(docs_url=None, redoc_url=None, openapi_url=None)
ui.mount("/static", StaticFiles(directory=ROOT / "storefront"), name="static")


@ui.api_route("/", methods=["GET", "HEAD"])
@ui.api_route("/ui", methods=["GET", "HEAD"])
@ui.api_route("/ui/", methods=["GET", "HEAD"])
async def index():
    return FileResponse(ROOT / "storefront/index.html", headers={"Cache-Control": "no-store"})


@ui.api_route("/health", methods=["GET", "HEAD"])
def health(events: bool = False):
    sink = get_sink()
    window = sink.window if isinstance(sink, IncidentController) else None
    recorder = "Unavailable"
    if get_mode() == "record" and isinstance(sink, IncidentController) and not sink.closed:
        recorder = ("Capturing" if window else
                    "Ready" if time.monotonic() >= ui.state.ready else "Warming up")
    try:
        with closing(sqlite3.connect(ui.state.db.as_uri() + "?mode=ro", uri=True, timeout=.15)) as db:
            db.execute("SELECT 1 FROM products LIMIT 1").fetchone()
        database = "Ready"
    except sqlite3.Error:
        database = "Unavailable"
    try:
        ui.state.cache.get("__st_health__")
        cache = "Ready"
    except Exception:
        cache = "Unavailable"
    result = {"service": "Festival Shop", "Recorder": recorder, "SQLite": database, "Cache": cache}
    if isinstance(sink, IncidentController):
        result.update(instance=ui.state.instance, destination=ui.state.destination,
                      delivery_match=ui.state.delivery_match, recorded=sink.recorded,
                      last_recorded=sink.last_recorded,
                      remaining_ms=max(0, int((window.deadline-sink.clock())*1000)) if window else 0,
                      diagnostics_dropped=activity.current.dropped if activity.current else 0)
    if isinstance(sink, IncidentController) and sink.cfg.sink == "aws":
        result["uploads"] = sink.writer.snapshot()
    if events:
        result["activity"] = activity.snapshot("shop")
    return result


@ui.api_route("/favicon.ico", methods=["GET", "HEAD"])
async def healthy():
    return Response(status_code=204)


@ui.get("/ui/bootstrap")
async def bootstrap(request: Request):
    if (request.client is None or request.client.host not in ("127.0.0.1", "::1")
            or request.headers.get("x-shop-ui") != "1"
            or request.headers.get("sec-fetch-site", "same-origin") != "same-origin"
            or request.headers.get("origin", str(request.base_url).rstrip("/")) != str(request.base_url).rstrip("/")):
        return Response(status_code=403)
    return JSONResponse(dict(token=issue_demo_token(sub="u-cust-1"), wait=max(0, ui.state.ready - time.monotonic())),
                        headers={"Cache-Control": "no-store", "Cross-Origin-Resource-Policy": "same-origin"})


def prepare(state=STATE):
    state.mkdir(parents=True, exist_ok=True)
    db = str(state / "festival-demo.db")
    seed_database(db)
    cfg = demo_config()
    if cfg.sink not in ("local", "aws"):
        raise ValueError("ST_SINK must be local or aws")
    ui.state.db = Path(db).resolve()
    ui.state.instance = activity.current.instance if activity.current else secrets.token_hex(6)
    ui.state.destination = activity.destination(cfg.sink, cfg.spool_dir)
    ui.state.delivery_match = DELIVERY_URL.rstrip("/") == "http://127.0.0.1:9100"
    activity.log("shop_start", destination=ui.state.destination, delivery_match=ui.state.delivery_match,
                 pre_seconds=cfg.pre_window_s, post_seconds=cfg.post_window_s)
    ui.state.cache = ShopCache()
    configure(config=cfg, db_path=db, cache=ui.state.cache, jwt_secret=secrets.token_urlsafe(48))
    admin = issue_demo_token(sub="u-admin-1", role="admin", ttl_s=DEMO_TTL)
    (state / "admin-token.txt").write_text(admin, encoding="ascii")
    # Allow shopping while history fills. The archive still reports actual coverage.
    ui.state.ready = time.monotonic() + min(30, cfg.pre_window_s) + 0.5


def bypass(scope):
    path = scope.get("path", "")
    return (scope.get("type") == "http" and scope["method"] in ("GET", "HEAD")
            and (path in {"/", "/ui", "/health", "/favicon.ico", "/static"}
                 or path.startswith(("/ui/", "/static/"))))


async def dispatch(scope, receive, send):
    if scope["type"] == "lifespan":
        prepare()
        try:
            await shop(scope, receive, send)
        finally:
            (STATE / "admin-token.txt").unlink(missing_ok=True)
        return
    await (ui if bypass(scope) else shop)(scope, receive, send)


app = TrustedHostMiddleware(dispatch, allowed_hosts=["127.0.0.1", "localhost"])
