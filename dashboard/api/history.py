"""Small single-server journal. All mutations run under the same writer lock."""
import json
import os
from pathlib import Path
import tempfile
import threading


class History:
    def __init__(self, path: Path):
        self.path = path
        self.lock = threading.Lock()
        self.warning = None
        self.rows = []
        try:
            data = json.loads(path.read_text(encoding="utf8"))
            if not isinstance(data, list) or any(not isinstance(r, dict) or
                    not {"id", "incident", "state", "digest", "build"} <= r.keys() for r in data):
                raise ValueError
            self.rows = data[:50]
        except FileNotFoundError:
            pass
        except (OSError, ValueError):
            self.warning = "Saved history is unreadable. New runs will stay in memory."

    def append(self, row):
        with self.lock:
            self.rows = [row, *self.rows[:49]]
            if self.warning:
                return
            tmp = None
            try:
                self.path.parent.mkdir(exist_ok=True, parents=True)
                with tempfile.NamedTemporaryFile("w", encoding="utf8", dir=self.path.parent,
                                                 delete=False) as out:
                    tmp = Path(out.name)
                    json.dump(self.rows, out, allow_nan=False)
                    out.flush()
                    os.fsync(out.fileno())
                os.replace(tmp, self.path)
            except (OSError, ValueError):
                self.warning = "Could not save history. New runs will stay in memory."
            finally:
                if tmp:
                    tmp.unlink(missing_ok=True)
