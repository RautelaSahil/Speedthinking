"""Run separately after the image build. Requires Finch and a running VM."""
import subprocess
import tempfile
from pathlib import Path

PROBE = """
import os, pathlib, socket
from speedthinking import worker
assert os.getuid() != 0
assert not any(k.startswith("AWS_") for k in os.environ)
assert not [n for _, n in socket.if_nameindex() if n != "lo"]
probe = pathlib.Path("/job/test.txt")
assert probe.read_text() == "mounted"
try:
    probe.write_text("unexpected write")
except OSError:
    pass
else:
    raise RuntimeError("writable input")
print("PASS: non-root, read-only input, no external network interface or AWS variables")
"""


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp) / "job"
        root.mkdir(mode=0o755)
        (root / "test.txt").write_text("mounted")
        subprocess.run(["finch", "run", "--rm", "--network", "none", "--read-only",
                        "--user", "10001:10001", "--cap-drop", "ALL", "-v", f"{root}:/job:ro",
                        "speedthinking-replay:task7", "python", "-I", "-B", "-c", PROBE],
                       check=True, timeout=60)
