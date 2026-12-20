"""Opt-in generation of fresh recordings from the supported demo scenarios."""
import argparse
import os
from pathlib import Path
import subprocess
import sys
import tempfile

from .scenarios.build import build
from speedthinking.package import load_package

EXAMPLE = Path(__file__).resolve().parent


def capture(scenario, spool):
    spool.mkdir(exist_ok=True, parents=True)
    with tempfile.TemporaryDirectory(dir=spool) as tmp:
        folder = Path(tmp).resolve()
        build(folder / "original", {1: "late", 4: "unseen"}.get(scenario, "original"))
        subprocess.run([sys.executable, "-m", "scenarios.experiment", "--record", str(folder),
                        "--incident", str(scenario)], cwd=EXAMPLE, check=True, timeout=45,
                        env={k: v for k, v in os.environ.items() if not k.startswith(("AWS_", "ST_"))})
        path, = folder.glob("ST-*.tar.gz")
        pkg = load_package(path, scope="interval" if scenario >= 3 else "trigger")
        target = spool / path.name
        # Publish only the completed capture. Do not import any replay report.
        if os.name == "nt":
            path.rename(target)
        else:
            target.hardlink_to(path)
        print(pkg.incident_id, pkg.failure.exc_type)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("scenario", type=int, choices=range(1, 5))
    args = parser.parse_args()
    capture(args.scenario, Path(os.environ.get("ST_SPOOL_DIR", EXAMPLE.parents[1] / "st_spool")))
