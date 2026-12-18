import json
import secrets
import tarfile
from dataclasses import replace

import pytest

from speedthinking.assembler import PackageTooLarge
from speedthinking.config import STConfig
from speedthinking.events import Event, FailureInfo, RequestRecord
from speedthinking.ring import Entry, Job
from speedthinking.sinks import LocalSink, SpoolFull


def entry(req, at, sig=None, padding=0):
    event = Event(seq=0, req=req, ord=0, kind="request", op="POST", t_ns=1, fp="0"*16,
                  args={"body": secrets.token_hex(padding)})
    record = RequestRecord(req=req, started_ns=1, ended_ns=2, events=[event],
                           started_mono=at-1, redactions={"drop": 2})
    failure = FailureInfo(req=req, signature=sig, exc_type="TypeError") if sig else None
    return Entry.capture(record, failure, at)


def job():
    return Job((), entry("t", 30, "original"), (), 30, 15, "deadline", {}, {}, 0)


def unpack(path):
    with tarfile.open(path) as tar:
        return {m.name.split("/")[1]: tar.extractfile(m).read() for m in tar}


def test_trimmed_metadata_and_integrity(tmp_path):
    cfg = STConfig(spool_dir=str(tmp_path), app_version="test", max_package_bytes=2500)
    source = replace(job(), post=(entry("a", 30.1, "original"), entry("b", 31, "different", 6000)))
    source.post[1].record.dropped_events = 3
    size = LocalSink(cfg).write(source)
    assert size <= cfg.max_package_bytes
    files = unpack(next(tmp_path.glob("*.tar.gz")))
    report = json.loads(files["capture-report.json"])
    failure = json.loads(files["failure.json"])
    assert report["trimmed_post"] == 1 and report["overlapping_requests"]
    assert report["repro_inputs_complete"] and not report["interval_complete"] and not report["faithful"]
    assert report["observed"]["secondary_failures"] == report["trimmed"]["secondary_failures"] == 1
    assert report["observed"]["redactions"]["drop"] == 6
    assert report["trimmed"]["dropped_events"] == 3 and report["dropped_events"] == 0
    assert failure["secondary_failures"] == [] and failure["repeat_count"] == 1
    assert failure["trimmed_signatures"] == {"different": 1}
    assert failure["failure_counts"]["observed"]["failures"] == 3
    assert json.loads(files["manifest.json"])["requests"] == ["t", "a"]
    assert source.post[0].record.events[0].phase == "incident"


def test_collision_quota_and_cleanup(tmp_path, monkeypatch):
    cfg = STConfig(spool_dir=str(tmp_path), app_version="test")
    original = tmp_path / "ST-11111111.tar.gz"
    original.write_bytes(b"existing evidence")
    source = job()
    ids = iter(["11111111", "22222222", "33333333"])
    monkeypatch.setattr("speedthinking.sinks.secrets.token_hex", lambda _: next(ids))
    LocalSink(cfg).write(source)
    assert original.read_bytes() == b"existing evidence"
    files = unpack(tmp_path / "ST-22222222.tar.gz")
    assert json.loads(files["manifest.json"])["incident_id"] == "ST-22222222"
    assert json.loads(files["capture-report.json"])["faithful"]
    with pytest.raises(SpoolFull):
        LocalSink(replace(cfg, spool_bytes=1)).write(source)
    with pytest.raises(PackageTooLarge):
        LocalSink(replace(cfg, max_package_bytes=10)).write(source)
    assert len(list(tmp_path.iterdir())) == 2


@pytest.mark.parametrize("changes", [dict(pre_loss={"admission": 1}), dict(pre_seconds=2),
                                     dict(post_loss={"admission": 1})])
def test_coverage(tmp_path, changes):
    LocalSink(STConfig(spool_dir=str(tmp_path), app_version="test")).write(replace(job(), **changes))
    report = json.loads(unpack(next(tmp_path.iterdir()))["capture-report.json"])
    assert not report["interval_complete"] and not report["faithful"]
    assert report["repro_inputs_complete"] == ("pre_loss" not in changes)


def test_secondary_details_and_trimmed_pre(tmp_path):
    source = replace(job(), pre=(entry("first", 1, padding=8000), entry("second", 10)),
                     post=(entry("after", 32, "different"),))
    cfg = STConfig(spool_dir=str(tmp_path), app_version="test", max_package_bytes=2500)
    LocalSink(cfg).write(source)
    files = unpack(next(tmp_path.iterdir()))
    assert json.loads(files["manifest.json"])["requests"] == ["second", "t", "after"]
    report = json.loads(files["capture-report.json"])
    assert report["trimmed_pre"] == 1 and not report["repro_inputs_complete"]
    assert json.loads(files["failure.json"])["secondary_failures"][0]["req"] == "after"


def test_interrupted_write_cleanup_and_recovery(tmp_path, monkeypatch):
    from speedthinking import sinks
    writer = LocalSink(STConfig(spool_dir=str(tmp_path), app_version="test"))

    def interrupt(file, *args):
        file.write(b"partial")
        raise OSError

    with monkeypatch.context() as patch:
        patch.setattr(sinks, "assemble", interrupt)
        with pytest.raises(OSError):
            writer.write(job())
    assert not list(tmp_path.iterdir())
    assert writer.write(job()) > 0
