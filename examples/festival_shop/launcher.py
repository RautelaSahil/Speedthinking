"""Run the example services together, independently of the dashboard."""
import argparse
import os
from pathlib import Path
import socket
import subprocess
import sys
import time

import httpx

EXAMPLE = Path(__file__).resolve().parent
ROOT = EXAMPLE.parents[1]
STATE = ROOT / ".st_dashboard"
MODULE = "examples.festival_shop.launcher"
SERVICES = {"shop": ("storefront:app", 8000), "delivery": ("delivery_mock.main:quotes", 9100)}
RESET = STATE / "demo.reset"


def register(parser):
    actions = parser.add_mutually_exclusive_group()
    actions.add_argument("action", nargs="?", choices=["reset"], help="restore stock, cache, sessions and delivery")
    actions.add_argument("--reset", action="store_true", help="same as reset")
    actions.add_argument("--stop", action="store_true", help="stop only the shop and delivery service")
    parser.set_defaults(extension=start)


def start(opts):
    if opts.stop:
        from dashboard.server import stop
        return stop(8000, 9100)
    if opts.reset or opts.action == "reset":
        return reset()
    main("demo")


def health(client, port, name):
    try:
        response = client.get(f"http://127.0.0.1:{port}/health")
    except (httpx.ConnectError, httpx.ConnectTimeout):
        return None
    except httpx.HTTPError:
        raise SystemExit(f"Cannot verify the service on port {port}.") from None
    try:
        data = response.json()
        if response.status_code == 200 and isinstance(data, dict) and data.get("service") == name:
            return data
    except ValueError:
        pass
    raise SystemExit(f"Port {port} does not belong to {name}. Check the running services.")


def reset():
    """Restart through the existing supervisor, or launch a stopped example."""
    STATE.mkdir(exist_ok=True)
    with httpx.Client(trust_env=False, timeout=httpx.Timeout(2, connect=.3)) as client:
        shop = health(client, 8000, "Festival Shop")
        delivery = health(client, 9100, "Delivery service")
        if bool(shop) != bool(delivery):
            # A partially stopped pair cannot acknowledge a supervisor restart.
            from dashboard.server import stop
            stop(8000, 9100)
            shop = None
        process = None
        if shop:
            from speedthinking.activity import destination
            expected = destination(os.getenv("ST_SINK", "local").lower(),
                                   os.getenv("ST_SPOOL_DIR") or ROOT / "st_spool")
            if shop.get("destination") and shop["destination"] != expected:
                raise SystemExit("The running shop uses a different store. Run 'st demo --stop' "
                                 "then 'st demo' in the intended terminal before resetting.")
            RESET.touch()
        else:
            options = ({"creationflags": subprocess.CREATE_NO_WINDOW} if os.name == "nt"
                       else {"start_new_session": True})
            with (STATE / "demo.log").open("ab") as log:
                process = subprocess.Popen([sys.executable, "-m", MODULE, "demo"], cwd=ROOT,
                                           stdin=subprocess.DEVNULL, stdout=log, stderr=log,
                                           env=dict(os.environ, ST_BACKGROUND="1"), **options)
        try:
            wait_for_reset(client, process)
        finally:
            if shop:
                RESET.unlink(missing_ok=True)


def wait_for_reset(client, process):
    deadline = time.monotonic() + 25
    while time.monotonic() < deadline:
        if process and process.poll() is not None:
            raise SystemExit("Example startup failed. See .st_dashboard/demo.log.")
        if not RESET.exists():
            current = health(client, 8000, "Festival Shop")
            quotes = health(client, 9100, "Delivery service")
            if (current and quotes and current.get("Recorder") in ("Ready", "Warming up")
                    and current.get("SQLite") == current.get("Cache") == "Ready"
                    and quotes.get("mode") == "ok" and quotes.get("delay_ms") == 0):
                print("Festival Shop reset. Delivery is normal. Reload the shop and refresh the Postman token.")
                print("Recorder:", current["Recorder"])
                print("Store:", current.get("destination", "unknown"))
                return
        time.sleep(.2)
    raise SystemExit("Reset timed out. Check the example terminal or .st_dashboard/demo.log.")


def supervise(services):
    from dashboard.server import stop

    for name, (_, port) in services.items():
        with socket.socket() as probe:
            try:
                probe.bind(("127.0.0.1", port))
            except OSError:
                sys.exit(f"{name} port {port} is already in use. Stop the previous process first.")
    STATE.mkdir(exist_ok=True)
    RESET.unlink(missing_ok=True)
    children = {}

    def launch(name):
        env = os.environ.copy()
        if name == "delivery":
            env.pop("ST_API_KEY", None)
        children[name] = subprocess.Popen([sys.executable, "-m", MODULE, name], cwd=ROOT, env=env)

    print("Shop http://127.0.0.1:8000", flush=True)
    try:
        for name in services:
            launch(name)
        while all(child.poll() is None for child in children.values()):
            if RESET.exists():
                stop(8000, 9100)
                # Wait until both lifespans have drained before replacing the DB and signing key.
                for name in SERVICES:
                    children[name].wait(timeout=12)
                for name in SERVICES:
                    launch(name)
                RESET.unlink(missing_ok=True)
            time.sleep(.2)
        if any(child.returncode for child in children.values()):
            sys.exit("An example service failed. Check its startup output.")
    except KeyboardInterrupt:
        pass
    finally:
        stop(*(services[name][1] for name in children))
        for child in children.values():
            child.wait(timeout=12)


def main(service=None):
    from dashboard.server import serve

    if service is None:
        parser = argparse.ArgumentParser()
        parser.add_argument("service", choices=("dashboard", *SERVICES, "demo", "all"))
        service = parser.parse_args().service
    if service in ("dashboard", "all") and not (ROOT / "dashboard/web/dist/index.html").is_file():
        sys.exit("Build the dashboard first with npm run build --prefix dashboard/web")
    if service == "demo":
        return supervise(SERVICES)
    if service == "all":
        return supervise({"dashboard": (None, 8100), **SERVICES})
    if service == "dashboard":
        from dashboard.api.main import create_app
        from .integration import festival
        return serve(create_app(integration=festival()), 8100)
    if service == "shop":
        print("Postman adminToken is written to .st_dashboard/admin-token.txt. Restarting resets demo stock.")
    os.environ.setdefault("ST_SPOOL_DIR", str(ROOT / "st_spool"))
    sys.path.insert(0, str(EXAMPLE))
    target, port = SERVICES[service]
    serve(target, port)


if __name__ == "__main__":
    main()
