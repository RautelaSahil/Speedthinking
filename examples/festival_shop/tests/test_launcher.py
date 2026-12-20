"""Exercise reset without connecting to the developer's running workspace."""
import argparse
from unittest.mock import Mock

import httpx
import pytest

from examples.festival_shop import launcher
from examples.festival_shop.integration import festival
import storefront


def test_paths_and_arguments():
    assert festival().spool == launcher.ROOT / "st_spool"
    assert storefront.STATE == launcher.STATE == launcher.ROOT / ".st_dashboard"
    parser = argparse.ArgumentParser()
    launcher.register(parser)
    assert parser.parse_args(["reset"]).action == "reset"
    assert parser.parse_args(["--reset"]).reset
    assert parser.parse_args(["--stop"]).stop
    with pytest.raises(SystemExit):
        parser.parse_args(["reset", "--stop"])


def test_health_rejects_unrelated_service():
    with httpx.Client(transport=httpx.MockTransport(lambda req: httpx.Response(200, json={"service": "Other"}))) as client:
        with pytest.raises(SystemExit, match="does not belong"):
            launcher.health(client, 8000, "Festival Shop")


@pytest.mark.parametrize("running", [True, False])
def test_reset_waits_for_clean_dependencies(monkeypatch, tmp_path, running):
    marker = tmp_path / "demo.reset"
    monkeypatch.setattr(launcher, "STATE", tmp_path)
    monkeypatch.setattr(launcher, "RESET", marker)
    spawn = Mock()
    spawn.return_value.poll.return_value = None
    monkeypatch.setattr(launcher.subprocess, "Popen", spawn)
    healthy = {"Recorder": "Warming up", "SQLite": "Ready", "Cache": "Ready"}
    fault = {"mode": "null_eta", "delay_ms": 0}
    replies = [healthy, fault] if running else [None, None]
    replies += [healthy, fault, healthy, {"mode": "ok", "delay_ms": 0}]
    calls = []

    def probe(client, port, name):
        calls.append(port)
        return replies.pop(0)

    def acknowledge(_):
        if running and len(calls) == 2:
            assert marker.exists()
            marker.unlink()

    monkeypatch.setattr(launcher, "health", probe)
    monkeypatch.setattr(launcher.time, "sleep", acknowledge)
    launcher.reset()
    assert spawn.call_count == int(not running)
    assert calls == [8000, 9100] * 3 and not marker.exists()


def test_reset_does_not_claim_success_on_failed_start(monkeypatch, tmp_path):
    monkeypatch.setattr(launcher, "STATE", tmp_path)
    monkeypatch.setattr(launcher, "health", lambda *_: None)
    spawn = Mock()
    spawn.return_value.poll.return_value = 1
    monkeypatch.setattr(launcher.subprocess, "Popen", spawn)
    with pytest.raises(SystemExit, match="startup failed"):
        launcher.reset()


def test_reset_refuses_to_reuse_a_different_destination(monkeypatch, tmp_path):
    monkeypatch.setattr(launcher, "STATE", tmp_path)
    monkeypatch.setattr(launcher, "RESET", tmp_path / "demo.reset")
    monkeypatch.setattr(launcher, "health", lambda *_: {"destination": "aws-aaaaaaaaaaaaaaaa"})
    monkeypatch.setenv("ST_SINK", "local")
    with pytest.raises(SystemExit, match="different store"):
        launcher.reset()
    assert not launcher.RESET.exists()
