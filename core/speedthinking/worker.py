"""Internal single-use interpreter. stdout is reserved for one validated result."""
from __future__ import annotations

import asyncio
import hashlib
import importlib
import os
import platform
import sys
from pathlib import Path

from . import __version__
from .jobs import Job, Result, digest, REF
from .package import load_package, InvalidPackage
from .replay import Replayer, _incomplete, socket_guard
from .store import valid_id
from .verification import JobError


def resolve(root, ref):
    if not REF.fullmatch(ref):
        raise JobError("invalid import")
    module, attr = ref.split(":")
    sys.path.insert(0, str(root))
    source = importlib.import_module(module)
    if not Path(source.__file__).resolve().is_relative_to(root):
        raise JobError("unexpected import origin")
    fn = getattr(source, attr)
    if not callable(fn):
        raise JobError("entry is not callable")
    return fn


async def run(root):
    job = Job.model_validate_json((root / "job.json").read_bytes(), strict=True)
    path = root / (valid_id(job.incident) + ".tar.gz")
    if (hashlib.sha256(path.read_bytes()).hexdigest() != job.archive_sha256
            or digest(root / "app") != job.source_sha256
            or (job.check and digest(root / "checks") != job.assertion_sha256)):
        raise JobError("changed evidence")
    checksum = None
    try:
        pkg = load_package(path, scope=job.scope)
        if pkg.incident_id != job.incident:
            raise InvalidPackage("incident ID mismatch")
        checksum = pkg.events_sha256
        with socket_guard() as stats:
            check = resolve(root / "checks", job.check) if job.check else None
            app = resolve(root / "app", job.app)
            if any(stats.values()):
                raise JobError("connection attempted at import")
        report = await Replayer(app).run(pkg.steps, pkg.failure, job.scope, pkg.coverage, check)
    except InvalidPackage as exc:
        report = _incomplete(exc)
        report.scope = job.scope
        report.mode = "verify" if job.check else "repro"
        report.unexecuted = report.coverage.get("selected", [])
    if job.sandbox:
        report.isolation = "finch(--network none)"
    return Result(run_id=job.run_id, incident=job.incident, source_sha256=job.source_sha256,
                  assertion_sha256=job.assertion_sha256, archive_sha256=job.archive_sha256,
                  events_sha256=checksum, python=platform.python_version(), sdk=__version__, report=report)


if __name__ == "__main__":
    output = os.dup(1)
    os.dup2(2, 1)
    result = asyncio.run(run(Path(sys.argv[1])))
    with os.fdopen(output, "wb") as pipe:
        pipe.write(result.model_dump_json().encode("utf8"))
