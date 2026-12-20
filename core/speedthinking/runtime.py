"""Runtime configuration, explicit HTTP client ownership, and `deps` proxy."""

from __future__ import annotations

import asyncio
from contextlib import nullcontext
from dataclasses import replace
from typing import Any, ContextManager

import httpx

from speedthinking.adapters.auth import Auth, AuthResult, JwtAuth, RecordingAuth
from speedthinking.adapters.cache import Cache, RecordingCache, TTLCache
from speedthinking.adapters.clock import Clock, RealClock, RecordingClock
from speedthinking.adapters.db import Db, RecordingDb, SqliteDb
from speedthinking.adapters.http import RecordingTransport, ReplayTransport
from speedthinking.adapters.rand import Rand, RealRand, RecordingRand
from speedthinking.config import STConfig, STMode
from speedthinking.controller import IncidentController
from speedthinking.matching import scope_var
from speedthinking.adapters.replay import ReplayAuth, ReplayCache, ReplayClock, ReplayDb, ReplayRand
from speedthinking.sinks import MemorySink, RecordSink


class ReplayAdapterUnavailableError(RuntimeError):
    """Raised fail-closed when replay touches an adapter with no replay implementation."""


class _FailClosedReplayAdapter:
    """Rejects any boundary call on an unconfigured/unimplemented replay adapter."""

    def __init__(self, name: str) -> None:
        self._name = name

    def __getattr__(self, item: str) -> Any:
        def _fail(*args: Any, **kwargs: Any) -> Any:
            raise ReplayAdapterUnavailableError(
                f"Replay mode fail-closed: adapter '{self._name}.{item}' is not implemented for replay"
            )

        return _fail


class _RuntimeState:
    def __init__(self) -> None:
        self.config: STConfig = STConfig.from_env()
        self.controller: IncidentController | None = None
        self.explicit_sink = False
        self.sink: RecordSink = MemorySink(
            max_records=self.config.memory_sink_records,
            max_bytes=self.config.memory_sink_bytes,
        )
        self.recorder_errors: int = 0
        self.dropped_inflight_requests: int = 0

        self._http_transport_override: httpx.AsyncBaseTransport | None = None
        self._http_client: httpx.AsyncClient | None = None
        self._retired_clients: list[httpx.AsyncClient] = []
        self._close_tasks: list[asyncio.Task[None]] = []

        self._real_clock: Clock = RealClock()
        self._real_rand: Rand = RealRand()
        self._real_auth: Auth = JwtAuth(secret="dev-insecure-default-secret", clock=self._real_clock)
        self._real_db: SqliteDb | None = None
        self._real_cache: Cache = TTLCache(clock=self._real_clock)

        self._rec_clock: RecordingClock = RecordingClock(
            self._real_clock, get_mode=self.get_mode, on_recorder_error=self.inc_recorder_error
        )
        self._rec_rand: RecordingRand = RecordingRand(
            self._real_rand, get_mode=self.get_mode, on_recorder_error=self.inc_recorder_error
        )
        self._rec_auth: RecordingAuth = RecordingAuth(
            self._real_auth, get_mode=self.get_mode, on_recorder_error=self.inc_recorder_error
        )
        self._rec_db: RecordingDb | None = None
        self._rec_cache: RecordingCache = RecordingCache(
            self._real_cache, get_mode=self.get_mode, on_recorder_error=self.inc_recorder_error
        )

    def get_mode(self) -> STMode:
        return self.config.mode

    def inc_recorder_error(self) -> None:
        self.recorder_errors += 1

    def _build_http_client(self) -> httpx.AsyncClient:
        mode = self.config.mode
        if mode == "replay":
            return httpx.AsyncClient(transport=ReplayTransport())
        inner = self._http_transport_override or httpx.AsyncHTTPTransport()
        if mode == "record":
            return httpx.AsyncClient(
                transport=RecordingTransport(
                    inner,
                    get_mode=self.get_mode,
                    on_recorder_error=self.inc_recorder_error,
                )
            )
        return httpx.AsyncClient(transport=inner)

    def _retire_http_client(self) -> None:
        if self._http_client is not None and not self._http_client.is_closed:
            try:
                loop = asyncio.get_running_loop()
                client = self._http_client
                self._http_client = None
                self._close_tasks.append(loop.create_task(client.aclose()))
            except RuntimeError:
                self._retired_clients.append(self._http_client)
                self._http_client = None

    def configure(
        self,
        *,
        mode: STMode | None = None,
        config: STConfig | None = None,
        http_transport: httpx.AsyncBaseTransport | None = None,
        db_path: str | None = None,
        jwt_secret: str | None = None,
        cache: Cache | None = None,
        sink: RecordSink | None = None,
    ) -> None:
        if config is not None:
            new_cfg = config
        elif mode is not None:
            new_cfg = replace(self.config, mode=mode)
        else:
            new_cfg = STConfig.from_env()

        if isinstance(self.sink, IncidentController):
            self.sink.stop()
        self.config = new_cfg
        self._http_transport_override = http_transport
        self._retire_http_client()
        self._http_client = self._build_http_client()

        if sink is not None:
            self.sink = sink
            self.explicit_sink = True
        elif not isinstance(self.sink, MemorySink):
            self.sink = MemorySink(
                max_records=new_cfg.memory_sink_records,
                max_bytes=new_cfg.memory_sink_bytes,
            )
            self.explicit_sink = False
        elif mode != "record":
            self.explicit_sink = False

        if jwt_secret is not None:
            self._real_auth = JwtAuth(secret=jwt_secret, clock=self._real_clock)
            self._rec_auth = RecordingAuth(
                self._real_auth, get_mode=self.get_mode, on_recorder_error=self.inc_recorder_error
            )

        if db_path is not None:
            self._real_db = SqliteDb(db_path)
            self._rec_db = RecordingDb(
                self._real_db, get_mode=self.get_mode, on_recorder_error=self.inc_recorder_error
            )

        if cache is not None:
            self._real_cache = cache
            self._rec_cache = RecordingCache(
                self._real_cache, get_mode=self.get_mode, on_recorder_error=self.inc_recorder_error
            )

    def startup(self) -> None:
        """Initialize runtime-owned shared HTTP client."""
        if self.config.mode == "record" and not self.explicit_sink and self.config.sink in ("local", "aws"):
            if self.controller is None or (self.controller.closed and self.controller.idle.is_set()):
                try:
                    self.controller = IncidentController(self.config)
                    self.sink = self.controller
                except Exception:
                    self.inc_recorder_error()
            elif self.controller.closed:
                self.inc_recorder_error()
        if self._http_client is None or self._http_client.is_closed:
            self._http_client = self._build_http_client()

    async def aclose(self) -> None:
        """Close runtime-owned shared HTTP clients cleanly."""
        if self.controller is not None:
            await self.controller.aclose()
        if self._close_tasks:
            tasks = list(self._close_tasks)
            self._close_tasks.clear()
            await asyncio.gather(*tasks, return_exceptions=True)
        clients = list(self._retired_clients)
        self._retired_clients.clear()
        if self._http_client is not None:
            clients.append(self._http_client)
            self._http_client = None
        for client in clients:
            if not client.is_closed:
                await client.aclose()

    def get_http_client(self) -> httpx.AsyncClient:
        if self._http_client is None or self._http_client.is_closed:
            self._http_client = self._build_http_client()
        return self._http_client

    def db_request_scope(self) -> ContextManager[None]:
        if self.config.mode == "replay" or self._real_db is None:
            return nullcontext()
        return self._real_db.request_scope()


_state = _RuntimeState()


_replay_clock = ReplayClock()
_replay_rand = ReplayRand()
_replay_db = ReplayDb()
_replay_auth = ReplayAuth()
_replay_cache = ReplayCache()


class _DepsProxy:
    """Proxy resolving boundary adapters according to active ST_MODE."""

    @property
    def http(self) -> httpx.AsyncClient:
        scope = scope_var.get()
        return scope.http if scope else _state.get_http_client()

    @property
    def clock(self) -> Clock:
        if scope_var.get() is not None:
            return _replay_clock
        mode = _state.config.mode
        if mode == "replay":
            return _FailClosedReplayAdapter("clock")  # type: ignore[return-value]
        if mode == "record":
            return _state._rec_clock
        return _state._real_clock

    @property
    def rand(self) -> Rand:
        if scope_var.get() is not None:
            return _replay_rand
        mode = _state.config.mode
        if mode == "replay":
            return _FailClosedReplayAdapter("rand")  # type: ignore[return-value]
        if mode == "record":
            return _state._rec_rand
        return _state._real_rand

    @property
    def auth(self) -> Auth:
        if scope_var.get() is not None:
            return _replay_auth
        mode = _state.config.mode
        if mode == "replay":
            return _FailClosedReplayAdapter("auth")  # type: ignore[return-value]
        if mode == "record":
            return _state._rec_auth
        return _state._real_auth

    @property
    def db(self) -> Db:
        if scope_var.get() is not None:
            return _replay_db
        mode = _state.config.mode
        if mode == "replay":
            return _FailClosedReplayAdapter("db")  # type: ignore[return-value]
        if _state._real_db is None or _state._rec_db is None:
            raise RuntimeError("Database not configured. Call configure(db_path=...) before using deps.db")
        if mode == "record":
            return _state._rec_db
        return _state._real_db

    @property
    def cache(self) -> Cache:
        if scope_var.get() is not None:
            return _replay_cache
        mode = _state.config.mode
        if mode == "replay":
            return _FailClosedReplayAdapter("cache")  # type: ignore[return-value]
        if mode == "record":
            return _state._rec_cache
        return _state._real_cache


deps = _DepsProxy()


def configure(
    *,
    mode: STMode | None = None,
    config: STConfig | None = None,
    http_transport: httpx.AsyncBaseTransport | None = None,
    db_path: str | None = None,
    jwt_secret: str | None = None,
    cache: Cache | None = None,
    sink: RecordSink | None = None,
) -> None:
    """Configure Speedthinking runtime mode, limits, and adapters."""
    if scope := scope_var.get():
        scope.cursor.fail("runtime reconfiguration during replay")
    _state.configure(
        mode=mode,
        config=config,
        http_transport=http_transport,
        db_path=db_path,
        jwt_secret=jwt_secret,
        cache=cache,
        sink=sink,
    )


def startup() -> None:
    """Initialize runtime-owned resources at app startup."""
    if scope := scope_var.get():
        scope.cursor.fail("runtime startup during replay")
    _state.startup()


async def aclose() -> None:
    """Close runtime-owned resources at app shutdown."""
    if scope := scope_var.get():
        scope.cursor.fail("host runtime shutdown during replay")
    await _state.aclose()


def get_mode() -> STMode:
    """Return the active Speedthinking mode."""
    return "replay" if scope_var.get() is not None else _state.get_mode()


def get_config() -> STConfig:
    """Return active STConfig."""
    return _state.config


def get_sink() -> RecordSink:
    """Return active RecordSink."""
    return _state.sink


def get_runtime_stats() -> dict[str, int]:
    """Return recorder error and dropped inflight counters."""
    controller = _state.controller
    uploads = {}
    if controller and controller.cfg.sink == "aws" and hasattr(controller.writer, "snapshot"):
        snapshot = controller.writer.snapshot()
        uploads = dict(upload_failures=snapshot["failed"], pending_uploads=snapshot["pending"],
                       published=snapshot["published"])
    return {
        **(dict(controller.stats, retention_high_water=controller.budget.peak) if controller else {}),
        **uploads,
        "recorder_errors": _state.recorder_errors,
        "dropped_inflight_requests": _state.dropped_inflight_requests,
    }


def _inc_recorder_error() -> None:
    _state.inc_recorder_error()


def _inc_dropped_inflight() -> None:
    _state.dropped_inflight_requests += 1


def _db_request_scope() -> ContextManager[None]:
    return _state.db_request_scope()


def issue_demo_token(*, sub: str, role: str = "customer", scope: str = "shop", ttl_s: float = 900.0) -> str:
    """Issue a JWT using the configured JwtAuth secret (for /login only)."""
    auth = _state._real_auth
    if not isinstance(auth, JwtAuth):
        raise RuntimeError("issue_demo_token requires JwtAuth")
    return auth.issue_token(sub=sub, role=role, scope=scope, ttl_s=ttl_s)


__all__ = [
    "AuthResult",
    "ReplayAdapterUnavailableError",
    "aclose",
    "configure",
    "deps",
    "get_config",
    "get_mode",
    "get_runtime_stats",
    "get_sink",
    "issue_demo_token",
    "startup",
]
