"""Runtime configuration, mode switching, and `deps` proxy."""

from __future__ import annotations

from typing import Literal

import httpx

from speedthinking.adapters.http import RecordingTransport, ReplayTransport

STMode = Literal["off", "record", "replay"]


class _RuntimeState:
    def __init__(self) -> None:
        self.mode: STMode = "off"
        self.http_transport: httpx.AsyncBaseTransport | None = None
        self._http_client: httpx.AsyncClient | None = None

    def configure(
        self,
        *,
        mode: STMode = "off",
        http_transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self.mode = mode
        self.http_transport = http_transport
        self._http_client = None

    def get_http_client(self) -> httpx.AsyncClient:
        if self.mode == "replay":
            # Fresh client backed by ReplayTransport (reads active cursor from context).
            return httpx.AsyncClient(transport=ReplayTransport())
        if self.mode == "record":
            inner = self.http_transport or httpx.AsyncHTTPTransport()
            return httpx.AsyncClient(transport=RecordingTransport(inner))
        inner = self.http_transport or httpx.AsyncHTTPTransport()
        return httpx.AsyncClient(transport=inner)


_state = _RuntimeState()


class _DepsProxy:
    """Proxy resolving boundary adapters according to active ST_MODE."""

    @property
    def http(self) -> httpx.AsyncClient:
        return _state.get_http_client()


deps = _DepsProxy()


def configure(
    *,
    mode: STMode = "off",
    http_transport: httpx.AsyncBaseTransport | None = None,
) -> None:
    """Configure Speedthinking runtime mode and optional transport override."""
    _state.configure(mode=mode, http_transport=http_transport)


def get_mode() -> STMode:
    """Return the active Speedthinking mode."""
    return _state.mode
