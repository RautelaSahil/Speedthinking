"""Fresh capture, unmodified archive, three independently staged builds."""
import os
import pytest

from scenarios.experiment import experiment


@pytest.mark.parametrize("scenario", [1, 2, 3, 4])
async def test_builds(tmp_path, scenario):
    sandbox = os.getenv("ST_TEST_FINCH") == "1"
    results = await experiment(tmp_path, scenario, sandbox)
    assert len({r.source_sha256 for r in results}) == len(results)
    assert len({r.archive_sha256 for r in results}) == 1
    assert len({r.events_sha256 for r in results}) == 1
    assert not (tmp_path / "shop.db").exists()
    for result in results:
        assert not result.report.db_attempts and not result.report.connect_attempts
        assert result.report.isolation.startswith("finch" if sandbox else "socket-guard")
        assert result.report.trace and not result.report.truncated
    original = results[0].report
    assert original.verdict == "Matched" and original.trigger_matched
    assert original.consumed_events == {1: 13, 2: 7, 3: 33, 4: 33}[scenario]
    assert not original.unconsumed_events
    if scenario == 4:
        assert original.observed_exception == "ArithmeticError"
        return
    _, wrong, fixed = results
    assert wrong.assertion_sha256 == fixed.assertion_sha256
    assert wrong.exit_code == 1 and wrong.report.code == "ASSERTION_FAILED"
    assert fixed.exit_code == 0 and fixed.report.verdict == "Resolved"
    assert all(c["passed"] for c in fixed.report.checks)
    assert [c["name"] for c in wrong.report.checks if not c["passed"]] == [
        {1: "discounted_response", 2: "handled_delivery_error", 3: "stale_key_invalidated"}[scenario]]
    assert fixed.report.observed_status == {1: 200, 2: 502, 3: 409}[scenario]
    if scenario == 1:
        assert fixed.report.unconsumed_events == 1
        assert [t["op"] for t in fixed.report.trace[-2:]] == ["proposed_commit", "proposed_set"]
