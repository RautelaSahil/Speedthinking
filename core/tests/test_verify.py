from types import SimpleNamespace

import httpx
import pytest

from speedthinking.config import STConfig
from speedthinking.context import RequestSession, enter_session, exit_session
from speedthinking.events import compute_fp
from speedthinking.matching import DivergenceError
from speedthinking.package import InvalidPackage
from speedthinking.redact import redact_sql_call
from speedthinking.verification import JobError, VerifyCursor
from test_replay_adapters import INSERT, event


def cursor(*events, check=lambda result: []):
    for i, e in enumerate(events):
        e.seq = i
    record = SimpleNamespace(req="r-001", events=events)
    step = SimpleNamespace(record=record, request=SimpleNamespace(args={"body": {"sku": "X"}}))
    return VerifyCursor(step, check)


def call(c, op, kind="db", **args):
    return c.consume(kind, op, compute_fp(kind, op, args), args)


def approve(result):
    return []


approve.effects = ("db.commit", "cache.delete", "cache.set")


@pytest.mark.parametrize("op", ["query", "execute"])
def test_sql_cannot_cross_transaction(op):
    begin, end = event("db", "begin"), event("db", "rollback")
    e = event("db", op)
    c = cursor(begin, e, end)
    with pytest.raises(DivergenceError):
        call(c, op)
    c = cursor(e, begin, end)
    call(c, "begin")
    with pytest.raises(DivergenceError):
        call(c, op)
    c = cursor(begin, e, end, event("db", "begin"), event("db", "rollback"))
    for action in ("begin", "rollback", "begin"):
        call(c, action)
    with pytest.raises(DivergenceError):
        call(c, op)


def test_proposed_commit_requires_every_statement_and_no_error():
    for error in (None, "sqlite3.IntegrityError"):
        c = cursor(event("db", "begin"), event("db", "query", error=error),
                   event("db", "execute"), event("db", "rollback"), check=approve)
        call(c, "begin")
        if error:
            call(c, "query")
        call(c, "execute")
        with pytest.raises(DivergenceError):
            call(c, "commit")
        assert not c.proposed
    with pytest.raises(InvalidPackage):
        cursor(event("db", "begin"))
    with pytest.raises(InvalidPackage):
        cursor(event("db", "rollback"))
    with pytest.raises(DivergenceError):
        call(cursor(check=approve), "commit")


def test_read_reordering_and_fifo_and_sticky_failure():
    c = cursor(event("clock", "now"), event("clock", "now"), event("db", "query"))
    assert call(c, "query").seq == 2
    assert [call(c, "now", "clock").seq for _ in range(2)] == [0, 1]
    with pytest.raises(DivergenceError):
        call(c, "now", "clock")
    with pytest.raises(DivergenceError):
        call(c, "execute")
    assert len(c.divergences) == 1 and c.divergences[0].actual == "clock.now"


@pytest.mark.parametrize("answer", [None, False, "ok", [" "], ["bad", 3], (), AssertionError()])
def test_invalid_assertion_contract(answer):
    def run(result):
        if isinstance(answer, BaseException):
            raise answer
        return answer

    c = cursor(check=run)
    c.response = httpx.Response(200, json={})
    with pytest.raises(JobError):
        c.evaluate()


@pytest.mark.parametrize("enabled,route,value,kept", [
    (False, "/orders/checkout", "ord-abc12345", False),
    (True, "/other", "ord-abc12345", False),
    (True, "/orders/checkout", "ord-abc12346", False),
    (True, "/orders/checkout", "secret", False),
    (True, "/orders/checkout", "ord-abc12345", True),
])
def test_generated_ids_require_same_request_evidence(enabled, route, value, kept):
    session = RequestSession("r-001", config=STConfig(demo_generated_order_ids=enabled))
    session.route = ("POST", route)
    token = enter_session(session)
    try:
        params = [value, "buyer", "WINTER-BLANKET", 1, 5, 1]
        assert redact_sql_call(INSERT, params)[0]["params"][0] != value
        session.events.append(event("rand", "hex", {"nbytes": 4}, {"value": "abc12345"}))
        values = redact_sql_call(INSERT, params)[0]["params"]
        assert (values[0] == value) is kept
        assert values[1].startswith("id_")
    finally:
        exit_session(token)
