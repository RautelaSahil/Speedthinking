"""Replay adapters are stateless. Their cursor belongs to the active request."""
from contextlib import contextmanager
from typing import Any, Sequence

from .auth import AuthResult
from ..matching import boundary, DivergenceError, UnsupportedRecording, scope_var
from ..redact import normalize_sql


class ReplayClock:
    def now(self) -> float:
        return boundary("clock", "now", {})["value"]

    def monotonic(self) -> float:
        return boundary("clock", "monotonic", {})["value"]


class ReplayRand:
    def random(self) -> float:
        return boundary("rand", "random", {})["value"]

    def hex(self, nbytes: int) -> str:
        return boundary("rand", "hex", {"nbytes": nbytes})["value"]


class ReplayAuth:
    def verify(self, token: str) -> AuthResult:
        return AuthResult.model_validate(boundary("auth", "verify", {"has_token": bool(token)}))


class ReplayDb:
    def query(self, sql: str, params: Sequence = ()) -> list[dict]:
        return boundary("db", "query", {"sql": normalize_sql(sql), "params": list(params)})["rows"]

    def execute(self, sql: str, params: Sequence = ()) -> int:
        return boundary("db", "execute", {"sql": normalize_sql(sql), "params": list(params)})["rowcount"]

    @contextmanager
    def transaction(self):
        scope = scope_var.get()
        boundary("db", "begin", {})
        scope.in_transaction = True
        try:
            yield
        except (DivergenceError, UnsupportedRecording):
            raise
        except BaseException:
            boundary("db", "rollback", {})
            raise
        else:
            boundary("db", "commit", {})
        finally:
            scope.in_transaction = False


class ReplayCache:
    def get(self, key: str) -> Any:
        return boundary("cache", "get", {"key": key})["value"]

    def set(self, key: str, value: Any, ttl_s: float) -> None:
        boundary("cache", "set", {"key": key, "value": value, "ttl_s": float(ttl_s)})

    def delete(self, key: str) -> None:
        boundary("cache", "delete", {"key": key})
