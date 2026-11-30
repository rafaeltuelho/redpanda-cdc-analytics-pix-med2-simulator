"""Settings from the environment, falling back to the repository's .env."""

from __future__ import annotations

import os
import re
from dataclasses import dataclass
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]


def _read_env(path: Path) -> dict[str, str]:
    env: dict[str, str] = {}
    if path.exists():
        for line in path.read_text().splitlines():
            m = re.match(r"^\s*([A-Za-z_][A-Za-z0-9_]*)=(.*)$", line)
            if m:
                env[m.group(1)] = m.group(2).strip().strip('"').strip("'")
    return env


@dataclass(frozen=True)
class Settings:
    rpsql_url: str          # host:port of Redpanda SQL
    topic_prefix: str
    pg_host: str
    pg_port: int
    pg_user: str
    pg_password: str
    # Redpanda SQL auth: a Cloud service account (client credentials) if set,
    # else RPSQL_TOKEN, else `rpk cloud auth token`.
    rpsql_client_id: str
    rpsql_client_secret: str
    rpsql_token: str
    cdc_timeout_s: float
    retention_ms: int       # topic retention; older rows are only in Iceberg

    @classmethod
    def load(cls) -> Settings:
        file_env = _read_env(Path(os.environ.get("MED2_ENV_FILE", ROOT / ".env")))

        def get(key: str, default: str = "") -> str:
            return os.environ.get(key) or file_env.get(key) or default

        url = get("RPSQL_URL")
        if not url:
            raise SystemExit("RPSQL_URL is not set (run `make byoc-setup`, which writes it to .env)")
        return cls(
            rpsql_url=url,
            topic_prefix=get("TOPIC_PREFIX"),
            pg_host=get("PG_HOST", "localhost"),
            pg_port=int(get("PG_PORT", "15432")),
            pg_user=get("PG_USER", "med"),
            pg_password=get("PG_PASSWORD", "med"),
            rpsql_client_id=get("RPSQL_CLIENT_ID"),
            rpsql_client_secret=get("RPSQL_CLIENT_SECRET"),
            rpsql_token=get("RPSQL_TOKEN"),
            cdc_timeout_s=float(get("CDC_TIMEOUT_S", "60")),
            retention_ms=int(get("RETENTION_MS", "3600000")),
        )
