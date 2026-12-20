"""Only project data needed for the inspector. Never return a raw archive event."""
import hashlib
import tempfile
from pathlib import Path

from speedthinking.events import BOUNDARY_KINDS
from speedthinking.package import InvalidPackage, load_package

from .workspace import Workspace


def inspect(store, incident, integration=None):
    integration = integration or Workspace()
    with tempfile.TemporaryDirectory() as tmp:
        path = store.fetch(incident, Path(tmp))
        interval_error = None
        try:
            pkg = load_package(path, scope="interval")
        except InvalidPackage as exc:
            interval_error = exc.code
            pkg = load_package(path)
        if pkg.incident_id != incident:
            raise InvalidPackage("incident ID mismatch")
        sha = hashlib.sha256(path.read_bytes()).hexdigest()
    requests = []
    for step in pkg.steps:
        record, a = step.record, step.request.args
        ops = [integration.operation(e) for e in record.events if e.kind in BOUNDARY_KINDS]
        body = a.get("body")
        requests.append(dict(req=record.req, phase=record.phase, path=integration.route(a["path"]),
                             method=step.request.op, name=integration.routes.get(a["path"], "Request"),
                             status=step.failure.status_code if step.failure else step.response.args["status_code"],
                             exception=step.failure.exc_type if step.failure else None,
                             calls=ops[:512], count=len(ops)))
        integration.annotate(requests[-1], body)
    trigger = next(r for r in requests if r["phase"] == "incident")
    exc = pkg.failure.exc_type
    original, profile = integration.select(trigger, exc)
    frame = next((f for f in reversed(pkg.failure.frames) if f.get("app")), {})
    return dict(incident=incident, digest=sha, events=pkg.events_sha256, exception=exc,
                signature=pkg.failure.signature, line=frame.get("lineno"),
                source=frame.get("file") if frame.get("file") in integration.sources else None,
                profile=profile, original=original, interval_error=interval_error,
                repeats=pkg.repeat_count, requests=requests, coverage=pkg.coverage)
