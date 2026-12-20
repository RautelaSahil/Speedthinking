"""Opt-in post-deployment test. Uploads a newly generated synthetic incident only."""
import argparse
import os
from pathlib import Path
import tempfile
from time import monotonic, sleep

from examples.festival_shop.capture import capture
from speedthinking.cloud import AwsStore


class PacedStore(AwsStore):
    next_request = 0.0

    def _request(self, *args, **kwargs):
        if not kwargs.get("s3"):
            sleep(max(0, self.next_request - monotonic()))
            self.next_request = monotonic() + .55
        return super()._request(*args, **kwargs)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--upload-synthetic", action="store_true", required=True)
    parser.parse_args()
    if os.getenv("ST_SINK") != "aws":
        parser.error("Load the AWS environment first.")
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        capture(3, root)
        archive, = root.glob("ST-*.tar.gz")
        incident = archive.name[:-7]
        store = PacedStore(root)
        start = monotonic()
        digest = store.publish(archive, start + 35)
        ack = monotonic()
        print(incident, digest, archive.stat().st_size, "bytes")
        archive.unlink()
        if incident not in store.list_ids(30):
            raise RuntimeError("Incident missing from newest page")
        listed = monotonic()
        package = store.inspect(incident, "interval")
        if len(package.steps) != 6 or sum(len(s.record.events) == 0 for s in package.steps):
            raise RuntimeError("Unexpected incident coverage")
        print(f"paced publication {(ack-start):.3f}s, listing {(listed-ack):.3f}s, "
              f"verified retrieval {(monotonic()-listed):.3f}s")


if __name__ == "__main__":
    main()
