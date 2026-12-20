import asyncio
import json
import shutil

import pytest

from speedthinking.cli import main
from speedthinking.jobs import Entry, JobService, launch
from speedthinking.store import LocalStore
from speedthinking.verification import JobError
from test_interval import archive

SOURCE = """
from speedthinking import deps
async def app(scope, receive, send):
    print("CANARY_APPLICATION_LOG")
    deps.clock.now()
    await send({"type":"http.response.start","status":200,"headers":[]})
    await send({"type":"http.response.body","body":b'{"message":"CANARY_RESPONSE"}'})
"""


@pytest.fixture
def setup_worker(tmp_path, archive):
    (tmp_path / "app.py").write_text(SOURCE)
    (tmp_path / "policy.py").write_text("def check(result): return []")
    return (LocalStore(tmp_path), archive.name[:-7], Entry(tmp_path, "app:app"), Entry(tmp_path, "policy:check"))


async def test_worker_timeout_registry_and_recovery(setup_worker, tmp_path):
    store, incident, app, check = setup_worker
    service = JobService(store, {"shop": app}, {"test": check}, sandbox=False)
    with pytest.raises(JobError):
        await service.run(incident, "app:app")
    with pytest.raises(JobError):
        await service.run(incident, "shop", profile="policy:check")
    with pytest.raises(JobError, match="timeout"):
        await launch(store, incident, app, check=check, timeout=.001)
    result = await service.run(incident, "shop", profile="test")
    assert result.report.verdict == "Resolved"
    assert "CANARY" not in result.model_dump_json()
    (tmp_path / "app.py").write_text(SOURCE.replace("deps.clock.now()", "deps.rand.random()"))
    result = await service.run(incident, "shop", profile="test")
    assert result.report.code == "BOUNDARY_MISMATCH"
    assert result.exit_code == 1 and result.report.checks == []
    assert service.pending == 0


async def test_missing_finch_no_fallback(setup_worker, monkeypatch):
    store, incident, app, check = setup_worker
    monkeypatch.setattr(shutil, "which", lambda name: None)
    with pytest.raises(JobError, match="Finch"):
        await launch(store, incident, app, check=check, sandbox=True)


async def test_queue_cancel(setup_worker, monkeypatch):
    store, incident, app, check = setup_worker
    service = JobService(store, {"shop": app}, {"test": check})
    started = asyncio.Event()

    async def block(*args, **kwargs):
        started.set()
        await asyncio.Event().wait()

    monkeypatch.setattr("speedthinking.jobs.launch", block)
    tasks = [asyncio.create_task(service.run(incident, "shop")) for _ in range(2)]
    await started.wait()
    with pytest.raises(JobError, match="queue"):
        await service.run(incident, "shop")
    for task in tasks:
        task.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)
    assert service.pending == 0


def test_cli_contract(setup_worker, tmp_path, capsys, monkeypatch):
    store, incident, app, check = setup_worker
    monkeypatch.chdir(tmp_path)
    def invoke(cmd, *args):
        status = main([cmd, "--store", ".", "--json", *args])
        return status, json.loads(capsys.readouterr().out)
    assert invoke("list")[1][0]["incident"] == incident
    assert invoke("inspect", incident)[1]["requests"]
    assert invoke("pull", incident)[0] == 0
    assert invoke("pull", incident)[0] == 3
    assert invoke("inspect", "../" + incident)[0] == 3
    args = [incident, "--app", app.ref, "--assert", check.ref]
    for stmt in ["raise AssertionError('CANARY')", "return None", "return False"]:
        (tmp_path / "policy.py").write_text("def check(result): " + stmt)
        status, data = invoke("verify", *args)
        assert status == 3 and data["code"] == "JOB_ERROR" and "CANARY" not in str(data)
    (tmp_path / "policy.py").write_text("def check(result): return ['CANARY']")
    status, data = invoke("verify", *args)
    assert status == 1 and data["report"]["code"] == "ASSERTION_FAILED"
    assert "CANARY" not in str(data)
    store._path(incident).write_bytes(b"invalid archive")
    assert invoke("verify", *args)[0] == 2
    assert invoke("list")[1][0]["status"] == "Incomplete"
