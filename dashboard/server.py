"""Run one loopback service. Local stop requests let Uvicorn drain its lifespan."""
import asyncio
import logging
from pathlib import Path
import socket
import time

import uvicorn
from speedthinking import activity

STATE = Path(__file__).resolve().parents[1] / ".st_dashboard"


def stop(*ports):
    STATE.mkdir(exist_ok=True)
    signals = [STATE / f"{port}.stop" for port in ports]
    for signal in signals:
        signal.touch()
    deadline = time.monotonic() + 12
    for port in ports:
        while True:
            with socket.socket() as probe:
                probe.settimeout(.2)
                if probe.connect_ex(("127.0.0.1", port)):
                    break
            if time.monotonic() >= deadline:
                raise SystemExit(f"Port {port} is still in use. Check the service terminal.")
            time.sleep(.15)


def serve(app, port):
    STATE.mkdir(exist_ok=True)
    activity.start({8000: "shop", 9100: "delivery", 8100: "dashboard"}.get(port, "server"), STATE)
    signal = STATE / f"{port}.stop"
    server = uvicorn.Server(uvicorn.Config(app, host="127.0.0.1", port=port,
                                           proxy_headers=False, access_log=False))
    # ASGI tracebacks may contain raw input. Preserve startup diagnostics.
    def safe_error(record):
        if record.exc_info:
            activity.log("server_exception")
            return False
        return True
    logging.getLogger("uvicorn.error").addFilter(safe_error)

    async def watch():
        while not signal.exists():
            await asyncio.sleep(.3)
        server.should_exit = True

    async def run(sock):
        monitor = asyncio.create_task(watch())
        try:
            await server.serve(sockets=[sock])
        finally:
            monitor.cancel()
            await asyncio.gather(monitor, return_exceptions=True)

    # Reserve the port before the application's lifespan can initialize state.
    with socket.socket() as sock:
        try:
            sock.bind(("127.0.0.1", port))
        except OSError:
            raise SystemExit(f"Port {port} is in use. Stop the previous service first.") from None
        signal.unlink(missing_ok=True)
        try:
            asyncio.run(run(sock))
        except KeyboardInterrupt:
            pass
