"""Independent adapter contracts for boundaries after the two checkout failures."""
import sqlite3
from contextlib import contextmanager

import httpx
import pytest

from speedthinking import deps
from speedthinking.adapters.http import ReplayTransport
from speedthinking.adapters.replay import ReplayDb
from speedthinking.events import Event, compute_fp
from speedthinking.matching import DivergenceError, ReplayCursor, ReplayScope, scope_var
from speedthinking.package import InvalidPackage, _operation

SQL = "select stock from products where sku = ?"
INSERT = "insert into orders (id, user_id, sku, qty, total, created_at) values (?, ?, ?, ?, ?, ?)"
KEY = "stock:WINTER-BLANKET"


def event(kind, op, args=None, result=None, error=None):
    args = args or {}
    return Event(kind=kind, op=op, args=args, result=result, seq=0, ord=0, req="r-001",
                 t_ns=1, error={"type": error, "msg": None} if error else None,
                 fp=compute_fp(kind, op, args))


@contextmanager
def using(events, client=None):
    cursor = ReplayCursor("r-001", events)
    token = scope_var.set(ReplayScope(cursor, client, executing=True))
    try:
        yield cursor
    finally:
        scope_var.reset(token)


def test_reads_are_fresh_and_falsy_values_survive():
    query = event("db", "query", {"sql": SQL, "params": ["WINTER-BLANKET"]},
                  {"rows": [{"stock": 5}], "rowcount": 1})
    cached = event("cache", "get", {"key": KEY}, {"hit": True, "value": {"qty": [2]}})
    for value in [None, False, 0]:
        read = event("cache", "get", {"key": KEY}, {"hit": value is not None, "value": value})
        with using([query, cached, read]) as cursor:
            rows = deps.db.query(SQL.upper(), ("WINTER-BLANKET",))
            assert rows[0]["stock"] == 5
            rows[0]["stock"] = 0
            copy = deps.cache.get(KEY)
            assert copy["qty"] == [2]
            copy["qty"].clear()
            assert deps.cache.get(KEY) is value
            assert cursor.remaining == 0
    with pytest.raises(RuntimeError, match="Missing replay"):
        ReplayDb().query(SQL)


def test_transaction_and_rng():
    events = [
        event("clock", "monotonic", result={"value": 41.0}),
        event("rand", "random", result={"value": 0.1}),
        event("db", "begin", result={"ok": True}),
        event("db", "execute", {"sql": "update products set stock = stock + ? where sku = ?",
                                "params": [-5, "WINTER-BLANKET"]}, {"rowcount": 0}),
        event("db", "commit", result={"ok": True}),
        event("cache", "delete", {"key": KEY}, {"ok": True}),
    ]
    with using(events) as cursor:
        assert deps.clock.monotonic() == 41
        assert deps.rand.random() == 0.1
        with deps.db.transaction():
            assert deps.db.execute("UPDATE products SET stock = stock + ? WHERE sku = ?",
                                   (-5, "WINTER-BLANKET")) == 0
        deps.cache.delete(KEY)
        assert not cursor.remaining


def test_transaction_control_follows_app():
    params = ["id_a", "id_b", "WINTER-BLANKET", 1, 5, 1]
    events = [
        event("db", "begin", result={"ok": True}),
        event("db", "execute", {"sql": INSERT, "params": params}, error="sqlite3.IntegrityError"),
        event("db", "rollback", result={"ok": True}),
    ]
    with using(events) as cursor:
        with pytest.raises(sqlite3.IntegrityError):
            with deps.db.transaction():
                deps.db.execute(INSERT, params)
        assert cursor.remaining == 0
    with using(events) as cursor:
        with pytest.raises(DivergenceError):
            with deps.db.transaction():
                with pytest.raises(sqlite3.IntegrityError):
                    deps.db.execute(INSERT, params)
        assert cursor.remaining == 1
        assert cursor.divergences[0].actual.startswith("db:commit:")
    with using(events) as cursor:
        with pytest.raises(DivergenceError):
            with deps.db.transaction():
                try:
                    deps.cache.delete(KEY)
                finally:
                    deps.clock.now()
        assert cursor.consumed == 1 and len(cursor.divergences) == 1
        assert cursor.divergences[0].actual.startswith("cache:delete:")
    with pytest.raises(InvalidPackage, match="order ID"):
        _operation(events[1])


@pytest.mark.parametrize("cls", [httpx.ReadTimeout, httpx.ConnectError])
async def test_transport_errors(cls):
    args = {"method": "POST", "url": "https://delivery.test/quote", "body": {"qty": 1}}
    recorded = event("http_out", "POST", args, error="httpx." + cls.__name__)
    async with httpx.AsyncClient(transport=ReplayTransport()) as client:
        with using([recorded], client) as cursor:
            with pytest.raises(cls):
                await deps.http.post(args["url"], json=args["body"])
            assert not cursor.remaining


@pytest.mark.parametrize("recorded", [
    event("http_out", "POST", {"method": "POST", "url": "http://mock/quote", "body": {}},
          error="httpx.Unknown"),
    event("db", "query", {"sql": SQL, "params": ["WINTER-BLANKET"]}, error="sqlite3.Unknown"),
    event("http_out", "POST", {"method": "POST", "url": "http://mock/quote", "body": {}},
          {"status_code": 200, "body": {}}),
    event("cache", "get", {"key": KEY}, {"hit": True, "value": None}),
    event("rand", "hex", {"nbytes": 2}, {"value": "not-hex"}),
])
def test_unsupported_result(recorded):
    with pytest.raises(InvalidPackage):
        _operation(recorded)
