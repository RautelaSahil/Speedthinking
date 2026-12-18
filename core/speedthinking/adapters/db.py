"""SQLite database adapters with request-scoped connections and explicit transactions."""

from __future__ import annotations

import sqlite3
from contextlib import contextmanager
from contextvars import ContextVar
from typing import Any, Callable, ContextManager, Iterator, Protocol, Sequence

from speedthinking.recorder import record_sync
from speedthinking.redact import redact_sql_call, redact_sql_rows


class Db(Protocol):
    """Protocol for database query, execute, and transaction ownership."""

    def query(self, sql: str, params: Sequence[Any] = ()) -> list[dict[str, Any]]: ...
    def execute(self, sql: str, params: Sequence[Any] = ()) -> int: ...
    def transaction(self) -> ContextManager[None]: ...


class _RequestDbSlot:
    """Holds one lazy request-scoped SQLite connection and its transaction state."""

    def __init__(self, db_path: str) -> None:
        self.db_path = db_path
        self.conn: sqlite3.Connection | None = None
        self.in_tx: bool = False

    def get_conn(self) -> sqlite3.Connection:
        if self.conn is None:
            self.conn = sqlite3.connect(
                self.db_path,
                check_same_thread=False,
                isolation_level=None,
            )
            self.conn.execute("PRAGMA journal_mode = WAL")
            self.conn.execute("PRAGMA busy_timeout = 5000")
        return self.conn

    def close(self) -> None:
        if self.conn is not None:
            try:
                if self.in_tx:
                    try:
                        self.conn.execute("ROLLBACK")
                    except Exception:
                        pass
                    self.in_tx = False
            finally:
                try:
                    self.conn.close()
                finally:
                    self.conn = None


_db_slot_var: ContextVar[_RequestDbSlot | None] = ContextVar("st_db_slot", default=None)


class SqliteDb:
    """SQLite adapter using request-scoped connections and explicit BEGIN/COMMIT/ROLLBACK."""

    def __init__(self, db_path: str) -> None:
        self.db_path = db_path

    @contextmanager
    def request_scope(self) -> Iterator[None]:
        """Bind a request-scoped connection slot and guarantee rollback + close on exit."""
        slot = _RequestDbSlot(self.db_path)
        token = _db_slot_var.set(slot)
        try:
            yield
        finally:
            try:
                slot.close()
            finally:
                _db_slot_var.reset(token)

    def _get_conn(self) -> tuple[sqlite3.Connection, bool]:
        slot = _db_slot_var.get()
        if slot is not None:
            return slot.get_conn(), False
        conn = sqlite3.connect(
            self.db_path,
            check_same_thread=False,
            isolation_level=None,
        )
        conn.execute("PRAGMA busy_timeout = 5000")
        return conn, True

    def query(self, sql: str, params: Sequence[Any] = ()) -> list[dict[str, Any]]:
        conn, ephemeral = self._get_conn()
        try:
            cur = conn.execute(sql, tuple(params))
            cols = [desc[0] for desc in (cur.description or ())]
            return [dict(zip(cols, row)) for row in cur.fetchall()]
        finally:
            if ephemeral:
                conn.close()

    def execute(self, sql: str, params: Sequence[Any] = ()) -> int:
        conn, ephemeral = self._get_conn()
        try:
            cur = conn.execute(sql, tuple(params))
            return int(cur.rowcount)
        finally:
            if ephemeral:
                conn.close()

    def begin_tx(self) -> None:
        """Start an explicit transaction on the active request-scoped connection."""
        slot = _db_slot_var.get()
        if slot is None:
            raise RuntimeError("SqliteDb.transaction() requires an active request_scope()")
        if slot.in_tx:
            raise RuntimeError("Nested SQLite transactions are not supported")
        conn = slot.get_conn()
        conn.execute("BEGIN")
        slot.in_tx = True

    def commit_tx(self) -> None:
        """Commit the active transaction."""
        slot = _db_slot_var.get()
        if slot is None or not slot.in_tx or slot.conn is None:
            return
        slot.conn.execute("COMMIT")
        slot.in_tx = False

    def rollback_tx(self) -> None:
        """Roll back the active transaction."""
        slot = _db_slot_var.get()
        if slot is None or not slot.in_tx or slot.conn is None:
            return
        try:
            slot.conn.execute("ROLLBACK")
        finally:
            slot.in_tx = False

    @contextmanager
    def transaction(self) -> Iterator[None]:
        """Explicit transaction boundary; rolls back on any exception."""
        if _db_slot_var.get() is None:
            with self.request_scope():
                self.begin_tx()
                try:
                    yield
                except BaseException:
                    self.rollback_tx()
                    raise
                else:
                    self.commit_tx()
            return

        self.begin_tx()
        try:
            yield
        except BaseException:
            self.rollback_tx()
            raise
        else:
            self.commit_tx()


class RecordingDb:
    """Recording wrapper around SqliteDb using allowlisted SQL/column capture."""

    def __init__(
        self,
        inner: SqliteDb,
        *,
        get_mode: Callable[[], str],
        on_recorder_error: Callable[[], None] | None = None,
    ) -> None:
        self._inner = inner
        self._get_mode = get_mode
        self._on_recorder_error = on_recorder_error

    def request_scope(self) -> ContextManager[None]:
        return self._inner.request_scope()

    def query(self, sql: str, params: Sequence[Any] = ()) -> list[dict[str, Any]]:
        params_snapshot = tuple(params)
        return record_sync(
            mode=self._get_mode(),
            kind="db",
            op="query",
            fn=lambda: self._inner.query(sql, params_snapshot),
            capture_args=lambda: redact_sql_call(sql, params_snapshot),
            capture_result=lambda rows: redact_sql_rows(sql, rows),
            on_recorder_error=self._on_recorder_error,
        )

    def execute(self, sql: str, params: Sequence[Any] = ()) -> int:
        params_snapshot = tuple(params)
        return record_sync(
            mode=self._get_mode(),
            kind="db",
            op="execute",
            fn=lambda: self._inner.execute(sql, params_snapshot),
            capture_args=lambda: redact_sql_call(sql, params_snapshot),
            capture_result=lambda rowcount: ({"rowcount": int(rowcount)}, False),
            on_recorder_error=self._on_recorder_error,
        )

    @contextmanager
    def transaction(self) -> Iterator[None]:
        if _db_slot_var.get() is None:
            with self._inner.request_scope():
                yield from self._tx_body()
            return
        yield from self._tx_body()

    def _tx_body(self) -> Iterator[None]:
        record_sync(
            mode=self._get_mode(),
            kind="db",
            op="begin",
            fn=self._inner.begin_tx,
            capture_args=lambda: ({}, False),
            capture_result=lambda _: ({"ok": True}, False),
            on_recorder_error=self._on_recorder_error,
        )
        try:
            yield
        except BaseException:
            record_sync(
                mode=self._get_mode(),
                kind="db",
                op="rollback",
                fn=self._inner.rollback_tx,
                capture_args=lambda: ({}, False),
                capture_result=lambda _: ({"ok": True}, False),
                on_recorder_error=self._on_recorder_error,
            )
            raise
        else:
            record_sync(
                mode=self._get_mode(),
                kind="db",
                op="commit",
                fn=self._inner.commit_tx,
                capture_args=lambda: ({}, False),
                capture_result=lambda _: ({"ok": True}, False),
                on_recorder_error=self._on_recorder_error,
            )
