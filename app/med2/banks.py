"""The three simulated institutions and access to their Postgres ledgers."""

from __future__ import annotations

import random
import string
from dataclasses import dataclass
from datetime import datetime, timezone

import psycopg

from .config import Settings

UTC = timezone.utc


@dataclass(frozen=True)
class Bank:
    code: str   # Postgres database name
    ispb: str
    name: str


BANKS = {
    "11111111": Bank("aurora", "11111111", "Banco Aurora"),
    "22222222": Bank("vento", "22222222", "Fintech Vento"),
    "33333333": Bank("cerrado", "33333333", "Banco Cerrado"),
}
AURORA = BANKS["11111111"]


def bank(ispb: str) -> Bank:
    return BANKS[ispb]


def connect(settings: Settings, b: Bank) -> psycopg.Connection:
    return psycopg.connect(host=settings.pg_host, port=settings.pg_port, user=settings.pg_user,
                           password=settings.pg_password, dbname=b.code, autocommit=True)


def pix_id(kind: str, ispb: str, ts: datetime | None = None) -> str:
    """32-char Pix identifier: kind ('E' payment, 'D' return) + ISPB + yyyyMMddHHmm + 11 chars."""
    ts = ts or datetime.now(UTC)
    suffix = "".join(random.choices(string.ascii_letters + string.digits, k=11))
    return f"{kind}{ispb}{ts.astimezone(UTC):%Y%m%d%H%M}{suffix}"
