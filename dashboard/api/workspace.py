"""Server-owned integration policy. Browser and archive data never supply import paths."""
from pathlib import Path


class Workspace:
    name = "Local archives"
    spool = Path("st_spool")
    services = ()
    routes = {}
    sources = ()
    candidates = ()
    names = {}
    checks = {}

    def register(self, folder):
        return {}, {}

    def route(self, path):
        return path if path in self.routes else "Other route"

    def select(self, trigger, exc):
        return None, None

    def operation(self, event):
        label = "Dependency error" if event.error else event.op.capitalize()
        return dict(seq=event.seq, kind=event.kind, op=event.op, label=label, data={})

    def annotate(self, request, body):
        """Optionally add approved, display-safe facts for the request."""
