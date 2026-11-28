"""A connection wrapper that records every statement for the dashboard's SQL trace.

TracedConn behaves like the psycopg connection the game code expects
(execute(...).fetchone()/fetchall()/rowcount and transaction()), and appends
one event per statement, BEGIN, COMMIT and ROLLBACK to a shared list:

    {"t_ms", "actor", "kind", "sql", "params", "rows", "rowcount", "status", "ms", "error", "sqlstate"}

Parameters are recorded next to the SQL, never interpolated into it.
"""
import time
from contextlib import contextmanager

import psycopg

PREVIEW_ROWS = 3


def _jsonable(v):
    if v is None or isinstance(v, (bool, int, float, str)):
        return v
    if isinstance(v, (list, tuple)):
        return [_jsonable(x) for x in v]
    if isinstance(v, dict):
        return {str(k): _jsonable(x) for k, x in v.items()}
    obj = getattr(v, "obj", None)          # psycopg Jsonb wrapper
    if obj is not None:
        return _jsonable(obj)
    return str(v)


class _Result:
    """The rows of one statement, already fetched (so they can be shown and returned)."""

    def __init__(self, rows, rowcount, status):
        self._rows = rows or []
        self._i = 0
        self.rowcount = rowcount
        self.statusmessage = status

    def fetchone(self):
        if self._i >= len(self._rows):
            return None
        self._i += 1
        return self._rows[self._i - 1]

    def fetchall(self):
        out = self._rows[self._i:]
        self._i = len(self._rows)
        return out


class TracedConn:
    def __init__(self, conn, sink: list | None, actor: str, t0: list):
        """sink: list to append events to (None disables tracing).
        t0: one-element list holding the perf_counter() value that is time zero."""
        self._c = conn
        self._sink = sink
        self._actor = actor
        self._t0 = t0
        self._txn_start = None

    def __getattr__(self, name):
        return getattr(self._c, name)

    def _now_ms(self):
        return round((time.perf_counter() - (self._t0[0] or time.perf_counter())) * 1000, 2)

    def _log(self, kind, **kw):
        if self._sink is None:
            return
        ev = {"t_ms": self._now_ms(), "actor": self._actor, "kind": kind}
        ev.update({k: v for k, v in kw.items() if v is not None})
        self._sink.append(ev)

    def note(self, kind, text):
        self._log(kind, status=text)

    def execute(self, sql, params=None):
        t = time.perf_counter()
        try:
            cur = self._c.execute(sql, params)
        except psycopg.Error as e:
            self._log("sql", sql=sql, params=_jsonable(list(params or ())),
                      ms=round((time.perf_counter() - t) * 1000, 2),
                      error=str(e).strip().splitlines()[0][:200], sqlstate=e.sqlstate)
            raise
        rows = cur.fetchall() if cur.description else None
        ms = round((time.perf_counter() - t) * 1000, 2)
        self._log("sql", sql=sql, params=_jsonable(list(params or ())), ms=ms, rowcount=cur.rowcount,
                  status=cur.statusmessage, rows=_jsonable(rows[:PREVIEW_ROWS]) if rows is not None else None)
        return _Result(rows, cur.rowcount, cur.statusmessage)

    @contextmanager
    def transaction(self):
        self._log("begin")
        t = time.perf_counter()
        try:
            with self._c.transaction():
                yield self
        except Exception as e:
            self._log("rollback", ms=round((time.perf_counter() - t) * 1000, 2),
                      error=f"{type(e).__name__}: {str(e).strip().splitlines()[0][:200] if str(e).strip() else ''}",
                      sqlstate=getattr(e, "sqlstate", None))
            raise
        self._log("commit", ms=round((time.perf_counter() - t) * 1000, 2))
