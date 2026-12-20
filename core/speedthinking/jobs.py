"""One-shot replay workers shared by the local CLI and registered dashboard builds."""
from __future__ import annotations

import asyncio
import hashlib
import os
import re
import shutil
import sys
import tempfile
import uuid
from dataclasses import dataclass
from pathlib import Path
from time import perf_counter
from typing import Literal

from pydantic import BaseModel, ConfigDict

from .replay import ReplayReport
from .store import Store, valid_id
from .verification import JobError

IMAGE = "speedthinking-replay:task7"
MAX_OUTPUT = 4 << 20
REF = re.compile(r"[a-zA-Z_]\w*(?:\.[a-zA-Z_]\w*)*:[a-zA-Z_]\w*", re.ASCII)


@dataclass(frozen=True)
class Entry:
    root: Path
    ref: str


class Job(BaseModel):
    model_config = ConfigDict(extra="forbid")
    run_id: str
    incident: str
    app: str
    check: str | None
    scope: Literal["interval", "trigger"]
    sandbox: bool
    source_sha256: str
    assertion_sha256: str | None
    archive_sha256: str


class Result(BaseModel):
    model_config = ConfigDict(extra="forbid")
    version: Literal[1] = 1
    run_id: str
    incident: str
    source_sha256: str
    assertion_sha256: str | None
    archive_sha256: str
    events_sha256: str | None
    python: str
    sdk: str
    elapsed_ms: float = 0
    report: ReplayReport

    @property
    def exit_code(self):
        return {"Matched": 0, "Resolved": 0, "Diverged": 1, "Incomplete": 2}[self.report.verdict]


def digest(root):
    h = hashlib.sha256()
    for path in sorted(root.rglob("*.py"), key=lambda p: p.relative_to(root).as_posix()):
        h.update(path.relative_to(root).as_posix().encode() + b"\x00")
        h.update(hashlib.sha256(path.read_bytes()).digest())
    return h.hexdigest()


def stage(entry, target):
    if not REF.fullmatch(entry.ref):
        raise JobError("invalid entry point")
    top = entry.ref.split(":")[0].split(".")[0]
    root = Path(entry.root).resolve()
    package = root / top
    paths = package.rglob("*.py") if package.is_dir() else [root / (top + ".py")]
    budget = 8 << 20
    count = 0
    for path in paths:
        count += 1
        if count > 512 or path.resolve() != path or not path.is_file():
            raise JobError("invalid source tree")
        with path.open("rb") as src:
            data = src.read(budget + 1)
        budget -= len(data)
        if budget < 0:
            raise JobError("source tree exceeds limit")
        output = target / path.relative_to(root)
        output.parent.mkdir(parents=True, exist_ok=True)
        output.write_bytes(data)
    if not count:
        raise JobError("no application source")
    return digest(target)


def command(job, root):
    if not job.sandbox:
        return [sys.executable, "-I", "-B", "-m", "speedthinking.worker", str(root)]
    finch = shutil.which("finch")
    if not finch:
        raise JobError("Finch unavailable")
    return [finch, "run", "--rm", "--name", "st-" + job.run_id, "--network", "none",
            "--read-only", "--user", "10001:10001", "--cap-drop", "ALL",
            "--memory", "512m", "--pids-limit", "64", "-v", f"{root}:/job:ro",
            IMAGE, "python", "-I", "-B", "-m", "speedthinking.worker", "/job"]


async def _execute(job, root, timeout):
    cmd = command(job, root)
    # Finch needs the host CLI's environment. No env is forwarded into the container.
    env = {k: v for k, v in os.environ.items() if not k.startswith(("ST_", "AWS_"))} if job.sandbox else {k: os.environ[k] for k in
                                  ("SystemRoot", "WINDIR", "TEMP", "TMP", "PATH") if k in os.environ}
    proc = await asyncio.create_subprocess_exec(*cmd, cwd=root, env=env, stdin=asyncio.subprocess.DEVNULL,
                                                stdout=asyncio.subprocess.PIPE,
                                                stderr=asyncio.subprocess.DEVNULL)

    async def receive():
        data = bytearray()
        while chunk := await proc.stdout.read(65536):
            data.extend(chunk)
            if len(data) > MAX_OUTPUT:
                raise JobError("worker report exceeds limit")
        if await proc.wait():
            raise JobError("worker failed")
        return Result.model_validate_json(bytes(data), strict=True)

    try:
        result = await asyncio.wait_for(receive(), timeout)
    finally:
        if proc.returncode is None:
            try:
                proc.kill()
            except ProcessLookupError:
                pass
            # Drain pending pipe data before waiting, including on overflow.
            await proc.communicate()
            if job.sandbox:
                cleanup = await asyncio.create_subprocess_exec(cmd[0], "rm", "-f", "st-" + job.run_id,
                                                               stdout=asyncio.subprocess.DEVNULL,
                                                               stderr=asyncio.subprocess.DEVNULL)
                try:
                    await asyncio.wait_for(cleanup.wait(), 10)
                except asyncio.TimeoutError:
                    cleanup.kill()
                    await cleanup.wait()
                    raise JobError("container cleanup timed out")
    for key in ("run_id", "incident", "archive_sha256", "source_sha256", "assertion_sha256"):
        if getattr(result, key) != getattr(job, key):
            raise JobError("worker identity mismatch")
    if (result.report.scope != job.scope or result.report.mode != ("verify" if job.check else "repro")
            or result.report.isolation.startswith("finch") != job.sandbox
            or (job.check and result.report.verdict == "Matched")
            or (not job.check and result.report.verdict == "Resolved")):
        raise JobError("unexpected report mode")
    return result


async def launch(store: Store, incident, app: Entry, *, check=None, scope="trigger",
                 sandbox=False, timeout=30, expected=None):
    """Trusted local launcher. Browser input must go through JobService."""
    start = perf_counter()
    valid_id(incident)
    if scope not in ("trigger", "interval") or (check and scope != "trigger"):
        raise JobError("verify requires trigger scope")
    with tempfile.TemporaryDirectory(prefix="st-run-") as tmp:
        root = Path(tmp).resolve() / "job"
        root.mkdir()
        path = await asyncio.to_thread(store.fetch, incident, root)
        job = Job(run_id=uuid.uuid4().hex, incident=incident, app=app.ref,
                  check=check.ref if check else None, scope=scope, sandbox=sandbox,
                  archive_sha256=hashlib.sha256(path.read_bytes()).hexdigest(),
                  source_sha256=stage(app, root / "app"),
                  assertion_sha256=stage(check, root / "checks") if check else None)
        if expected is not None and expected != (job.archive_sha256, job.source_sha256, job.assertion_sha256):
            raise JobError("staged evidence changed")
        (root / "job.json").write_text(job.model_dump_json(), encoding="utf8")
        if sandbox:
            # The mounted job contains only staged sources and the sanitized archive.
            for p in [root, *root.rglob("*")]:
                p.chmod(0o755 if p.is_dir() else 0o644)
        try:
            result = await _execute(job, root, timeout)
        except asyncio.TimeoutError as exc:
            raise JobError("worker timeout") from exc
        except (ValueError, OSError) as exc:
            raise JobError("invalid worker response") from exc
        if (hashlib.sha256(path.read_bytes()).hexdigest() != job.archive_sha256
                or digest(root / "app") != job.source_sha256
                or (check and digest(root / "checks") != job.assertion_sha256)):
            raise JobError("staged evidence changed")
        result.elapsed_ms = round((perf_counter() - start) * 1000, 3)
        return result


class JobService:
    """One active worker and one waiting job per service on a single event loop."""
    def __init__(self, store, builds, profiles, *, sandbox=True, timeout=30):
        self.store, self.builds, self.profiles = store, dict(builds), dict(profiles)
        self.sandbox = sandbox
        self.timeout = timeout
        self.lock = asyncio.Lock()
        self.pending = 0

    async def run(self, incident, build, *, profile=None, scope="trigger", expected=None, on_start=None):
        if build not in self.builds or (profile is not None and profile not in self.profiles):
            raise JobError("unknown registry entry")
        if self.pending >= 2:
            raise JobError("queue full")
        self.pending += 1
        try:
            async with self.lock:
                if on_start:
                    on_start()
                return await launch(self.store, incident, self.builds[build],
                                    check=self.profiles.get(profile), scope=scope, sandbox=self.sandbox,
                                    expected=expected, timeout=self.timeout)
        finally:
            self.pending -= 1
