"""Redpanda SQL client: a Postgres-wire connection plus a log of every statement it ran.

The log is what the UI's query inspector shows: title, SQL with the parameters inlined,
latency and row count.
"""

from __future__ import annotations

import base64
import json
import subprocess
import threading
import time
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone

import psycopg
from psycopg.rows import dict_row

from .config import Settings


@dataclass
class QueryRecord:
    seq: int
    title: str
    sql: str
    ms: float
    rows: int
    at: str
    stage: str = ""
    error: str = ""

    def dict(self) -> dict:
        return asdict(self)


def _jwt_exp(token: str) -> float:
    try:
        payload = token.split(".")[1]
        payload += "=" * (-len(payload) % 4)
        return float(json.loads(base64.urlsafe_b64decode(payload))["exp"])
    except (IndexError, KeyError, ValueError):
        return 0.0


class RedpandaSQL:
    def __init__(self, settings: Settings):
        self.s = settings
        self.prefix = settings.topic_prefix
        self._conn: psycopg.Connection | None = None
        self._token = settings.rpsql_token
        self._lock = threading.Lock()
        self.log: list[QueryRecord] = []
        self.stage = ""   # set by the caller; tags each record with the MED stage
        self.on_record = None   # called with each new QueryRecord (the UI streams them)

    # ------------------------------------------------------------------ tables

    def table(self, name: str) -> str:
        return f"default_redpanda_catalog=>{self.prefix}{name}"

    @property
    def ledger(self) -> str:
        return self.table("pix_ledger")

    @property
    def med_events(self) -> str:
        return self.table("med_events")

    # ------------------------------------------------------------------ connection

    def _auth(self) -> dict:
        host, _, port = self.s.rpsql_url.rpartition(":")
        base = dict(host=host, port=int(port or 5432), dbname="oxla", sslmode="require",
                    autocommit=True, connect_timeout=15, row_factory=dict_row,
                    # A connection dropped silently (laptop sleep, Wi-Fi change, NAT timeout) would
                    # leave a query waiting forever and freeze the CDC ticker. TCP keepalives turn
                    # it into an OperationalError within about a minute, and query() reconnects.
                    keepalives=1, keepalives_idle=30, keepalives_interval=10, keepalives_count=3)
        if self.s.rpsql_client_id:
            return base | dict(user=self.s.rpsql_client_id, password=self.s.rpsql_client_secret,
                               options="auth_method=client_secret")
        if not self._token or _jwt_exp(self._token) < time.time() + 120:
            self._token = subprocess.run(["rpk", "cloud", "auth", "token"], capture_output=True,
                                         text=True, check=True).stdout.strip()
        return base | dict(user="ignored", password=self._token, options="auth_method=bearer")

    def _connection(self) -> psycopg.Connection:
        if self._conn is None or self._conn.closed:
            self._conn = psycopg.connect(**self._auth())
        return self._conn

    # ------------------------------------------------------------------ queries

    def query(self, title: str, sql: str, params: list | tuple = (), log: bool = True) -> list[dict]:
        with self._lock:
            for attempt in (1, 2):
                conn = self._connection()
                started = time.perf_counter()
                try:
                    rows = conn.execute(sql, params).fetchall()
                    ms = (time.perf_counter() - started) * 1000
                    if log:
                        self._record(title, sql, params, ms, len(rows))
                    return rows
                except psycopg.OperationalError:
                    # Expired token or dropped connection: reconnect once.
                    self._conn = None
                    self._token = "" if not self.s.rpsql_client_id else self._token
                    if attempt == 2:
                        raise
                except psycopg.Error as e:
                    if log:
                        self._record(title, sql, params, (time.perf_counter() - started) * 1000, 0,
                                     error=str(e).strip().splitlines()[0])
                    raise
        return []

    def _record(self, title, sql, params, ms, rows, error="") -> None:
        try:
            text = psycopg.ClientCursor(self._connection()).mogrify(sql, params)
        except Exception:  # noqa: BLE001 - display only
            text = sql
        self.log.append(QueryRecord(
            seq=len(self.log) + 1, title=title, sql=_tidy(text), ms=round(ms, 1), rows=rows,
            at=datetime.now(timezone.utc).isoformat(timespec="milliseconds"), stage=self.stage,
            error=error))
        if self.on_record:
            self.on_record(self.log[-1])


def _tidy(sql: str) -> str:
    lines = [line.rstrip() for line in sql.strip().splitlines()]
    indent = min((len(l) - len(l.lstrip()) for l in lines[1:] if l.strip()), default=0)
    return "\n".join([lines[0]] + [l[indent:] for l in lines[1:]])
