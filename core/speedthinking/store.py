"""Read-side incident storage with stable newest-first discovery."""
from __future__ import annotations

import hashlib
import re
from datetime import datetime, timezone
from functools import lru_cache
from pathlib import Path
from typing import Protocol

from .package import InvalidPackage, MAX_COMPRESSED, load_package


class Store(Protocol):
    def list_summaries(self, limit: int, cursor: str | None = None) -> dict: ...
    def list_ids(self, limit: int) -> list[str]: ...
    def fetch(self, incident: str, destination: Path) -> Path: ...


def valid_id(value):
    if not re.fullmatch(r"ST-[0-9a-f]{8}", value):
        raise ValueError("invalid incident ID")
    return value


class LocalStore:
    def __init__(self, root):
        self.root = Path(root).resolve()

    def list_ids(self, limit=50):
        return [s["incident"] for s in self.list_summaries(limit)["items"]]

    @lru_cache(maxsize=512)
    def _summary(self, incident, stamp):
        try:
            pkg = self.inspect(incident)
            created = datetime.fromisoformat(pkg.created_at.replace("Z", "+00:00"))
            if not created.tzinfo:
                raise ValueError("missing timezone")
            path = self._path(incident)
            with path.open("rb") as src:
                digest = hashlib.sha256(src.read(MAX_COMPRESSED + 1)).hexdigest()
            return dict(incident=incident, created=created.astimezone(timezone.utc).isoformat(timespec="microseconds"),
                        exception=pkg.failure.exc_type, repeats=pkg.repeat_count, digest=digest,
                        route=pkg.steps[0].request.args["path"], status="Ready")
        except (OSError, ValueError, AttributeError, OverflowError) as exc:
            return dict(incident=incident, created="", status="Incomplete",
                        reason=getattr(exc, "code", "INVALID_ARCHIVE"))

    def list_summaries(self, limit=50, cursor=None):
        if not 1 <= limit <= 100:
            raise ValueError("invalid limit")
        def key(row):
            return row["created"] + "!" + row["incident"]

        rows = []
        for path in self.root.glob("ST-*.tar.gz"):
            try:
                incident = valid_id(path.name[:-7])
                stat = self._path(incident).stat()
                row = self._summary(incident, (stat.st_ino, stat.st_mtime_ns, stat.st_size))
                if cursor is None or key(row) < cursor:
                    rows.append(dict(row))
            except (OSError, ValueError):
                continue
        rows.sort(key=key, reverse=True)
        return dict(items=rows[:limit], cursor=key(rows[limit-1]) if len(rows) > limit else None)

    def _path(self, incident):
        path = self.root / (valid_id(incident) + ".tar.gz")
        if path.is_symlink() or path.resolve().parent != self.root or not path.is_file():
            raise ValueError("unknown incident")
        return path

    def fetch(self, incident, destination):
        path = self._path(incident)
        with path.open("rb") as src:
            data = src.read(MAX_COMPRESSED + 1)
        if len(data) > MAX_COMPRESSED:
            raise InvalidPackage("archive exceeds size limit")
        target = destination / path.name
        with target.open("xb") as out:
            out.write(data)
        return target

    def inspect(self, incident, scope="trigger"):
        package = load_package(self._path(incident), scope=scope)
        if package.incident_id != incident:
            raise InvalidPackage("incident ID mismatch")
        return package
