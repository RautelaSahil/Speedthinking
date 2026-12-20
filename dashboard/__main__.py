"""Local management server. No application process is required."""
import argparse
from importlib.metadata import entry_points
import sys


def register(parser):
    parser.add_argument("--standalone", action="store_true", help="inspect archives without a project integration")
    parser.add_argument("--stop", action="store_true", help="stop only the local dashboard")
    parser.set_defaults(extension=start)


def start(opts=None):
    from .server import serve, stop
    if opts and opts.stop:
        return stop(8100)
    from .api.main import DIST, create_app

    if not (DIST / "index.html").is_file():
        sys.exit("Build the dashboard first with npm run build --prefix dashboard/web")
    provider = next(iter(entry_points(group="speedthinking.workspace", name="local")), None)
    integration = None if getattr(opts, "standalone", False) or not provider else provider.load()()
    print("Speedthinking http://127.0.0.1:8100", flush=True)
    serve(create_app(integration=integration), 8100)


if __name__ == "__main__":
    # Preserve the original python -m dashboard commands for existing checkouts.
    parser = argparse.ArgumentParser()
    parser.add_argument("service", choices=("dashboard", "shop", "delivery", "demo", "all"),
                        default="all", nargs="?")
    from examples.festival_shop.launcher import main
    main(parser.parse_args().service)
