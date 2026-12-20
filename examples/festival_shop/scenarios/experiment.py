"""Generate fresh local incident archives and compare three builds, offline."""
from __future__ import annotations

import argparse
import asyncio
import json
from pathlib import Path
import subprocess
import sys
import tempfile

from speedthinking.jobs import Entry, JobService
from speedthinking.store import LocalStore
from .build import build

ROOT = Path(__file__).resolve().parents[1]


def record(folder, scenario):
    # Run fixtures in a separate interpreter to guarantee independent SDK keys.
    sys.path[:0] = [str(folder / "original"), str(ROOT / "tests")]
    if scenario in (1, 2):
        from test_m3_replay import capture
        asyncio.run(capture(folder, scenario, late_coupon=scenario == 1))
    else:
        from test_m4_incident3 import capture, InventoryStateError
        asyncio.run(capture(folder, expected_error=ArithmeticError if scenario == 4 else InventoryStateError))


async def experiment(folder, scenario, sandbox=False):
    variants = {"original": {1: "late", 4: "unseen"}.get(scenario, "original")}
    if scenario != 4:
        variants.update(wrong="wrong", fixed="fixed")
    for name, variant in variants.items():
        build(folder / name, variant)
    subprocess.run([sys.executable, "-m", "scenarios.experiment", "--record", str(folder),
                    "--incident", str(scenario)], cwd=ROOT, check=True, timeout=30)
    store = LocalStore(folder)
    incident, = store.list_ids()
    profiles = {"policy": Entry(ROOT, f"scenarios.incident{scenario}_assert:check")}
    builds = {name: Entry(folder / name, "demo_app.main:app") for name in variants}
    service = JobService(store, builds, profiles, sandbox=sandbox)
    results = []
    for name in builds:
        scope = "interval" if name == "original" and scenario >= 3 else "trigger"
        result = await service.run(incident, name, profile=None if name == "original" else "policy", scope=scope)
        (folder / f"{name}.json").write_text(result.model_dump_json(indent=2), encoding="utf8")
        print(incident, name, result.report.verdict, result.report.code or "",
              result.report.consumed_events, "calls", result.archive_sha256[:12], flush=True)
        results.append(result)
    return results


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--incident", type=int, choices=range(1, 5), default=3)
    parser.add_argument("--record", type=Path, help=argparse.SUPPRESS)
    parser.add_argument("--sandbox", action="store_true")
    args = parser.parse_args()
    if args.record:
        record(args.record, args.incident)
    else:
        folder = Path(tempfile.mkdtemp(prefix="experiment-", dir=ROOT))
        print("Sources, archive and reports:", folder, flush=True)
        asyncio.run(experiment(folder, args.incident, args.sandbox))
