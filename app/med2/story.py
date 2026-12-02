"""What the web UI needs besides the engine: the presenter's story and a live event stream.

- Story: runs the simulator (it plays SPI, the Pix settlement layer) for background traffic,
  the scripted scam and the victim's report, the same commands as `make traffic|scam|report`.
- Bus: an in-memory event log the API streams to the browser over SSE (server-sent events).
- Ticker: polls Redpanda SQL for the newest CDC records in pix_ledger and med_events, so the
  UI's event ticker reads through the same SQL interface as the engine.
"""

from __future__ import annotations

import logging
import os
import re
import signal
import subprocess
import threading
import time
from collections import deque
from datetime import datetime, timedelta, timezone

from .config import ROOT, Settings
from .recovery import Engine
from .rpsql import QueryRecord, RedpandaSQL

log = logging.getLogger("med2.story")
SIM_DIR = ROOT / "simulator"
VICTIM = "AUR-118204"   # the scripted scam's victim (simulator/med2sim.py)


class Bus:
    """Append-only event log with sequence numbers; SSE clients wait for anything newer."""

    def __init__(self, size: int = 3000):
        self.events: deque[dict] = deque(maxlen=size)
        self.seq = 0
        self.cv = threading.Condition()

    def publish(self, kind: str, data: dict) -> None:
        with self.cv:
            self.seq += 1
            self.events.append({"seq": self.seq, "type": kind, "data": data})
            self.cv.notify_all()

    def since(self, seq: int, timeout: float = 15) -> list[dict]:
        with self.cv:
            if self.seq <= seq:
                self.cv.wait(timeout)
            return [e for e in self.events if e["seq"] > seq]


# "  14:02:10  AUR-118204 -> VEN-000417      R$ 5.000,00  E1111111120261130...": one scam hop
SCAM_LINE = re.compile(r"^\s+(\d\d:\d\d:\d\d)\s+(\S+) -> (\S+)\s+R\$ ([\d.,]+)\s+(\S+)\s*$")
REPORT_LINE = re.compile(r"opened (\S+) on root (\S+)")


def _cents(brl: str) -> int:
    """'5.000,00' -> 500000. The simulator always prints two decimals."""
    return int(re.sub(r"\D", "", brl))


class Story:
    def __init__(self, engine: Engine, bus: Bus):
        self.engine, self.bus = engine, bus
        self.lock = threading.Lock()
        self.traffic: subprocess.Popen | None = None
        self.traffic_rate = 2.0
        self.scam: dict | None = None        # {running, lines, root, error}
        self.recovery_id: str | None = None

    # ------------------------------------------------------------------ simulator

    def _sim(self, *args: str) -> subprocess.Popen:
        return subprocess.Popen(["uv", "run", "--quiet", "med2sim.py", *args], cwd=SIM_DIR,
                                stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, bufsize=1,
                                env=os.environ | {"PYTHONUNBUFFERED": "1"}, start_new_session=True)

    def state(self) -> dict:
        case = self.engine.cases.get(self.recovery_id) if self.recovery_id else None
        return {"traffic": self.traffic_on, "traffic_rate": self.traffic_rate, "scam": self.scam,
                "recovery_id": self.recovery_id, "victim": VICTIM,
                "case": case.dict() if case else None}

    @property
    def traffic_on(self) -> bool:
        return self.traffic is not None and self.traffic.poll() is None

    def set_traffic(self, on: bool, rate: float | None = None) -> dict:
        with self.lock:
            if rate and rate != self.traffic_rate:
                self.traffic_rate = rate
                self._stop_traffic()
            if on and not self.traffic_on:
                self.traffic = self._sim("traffic", "--rate", str(self.traffic_rate))
                threading.Thread(target=self.traffic.stdout.read, daemon=True).start()   # drain output
            elif not on:
                self._stop_traffic()
        self.bus.publish("story", {"traffic": self.traffic_on})
        return self.state()

    def _stop_traffic(self) -> None:
        if self.traffic_on:
            # Signal the whole process group: `uv run` doesn't pass SIGINT on to the simulator,
            # so signalling uv alone leaves the simulator running with no parent.
            pgid = self.traffic.pid      # start_new_session makes uv the group leader
            os.killpg(pgid, signal.SIGINT)   # the simulator stops cleanly on Ctrl+C
            try:
                self.traffic.wait(5)
            except subprocess.TimeoutExpired:
                os.killpg(pgid, signal.SIGKILL)
                self.traffic.wait()
        self.traffic = None

    def start_scam(self, speed: float = 10.0) -> dict:
        with self.lock:
            if self.scam and self.scam["running"]:
                raise RuntimeError("the scam is already running")
            self.scam = {"running": True, "lines": [], "root": None, "error": None, "started_at": _now()}
            self.recovery_id = None
            proc = self._sim("scam", "--speed", str(speed))
        threading.Thread(target=self._follow_scam, args=(proc,), daemon=True).start()
        self.bus.publish("story", {"scam": self.scam})
        return self.state()

    def _follow_scam(self, proc: subprocess.Popen) -> None:
        out = []
        for line in proc.stdout:
            out.append(line.rstrip())
            m = SCAM_LINE.match(line)
            if not m:
                continue
            at, payer, payee, amount, e2e = m.groups()
            hop = {"at": at, "payer": payer, "payee": payee, "amount": _cents(amount), "e2e": e2e,
                   "kind": "CASH_OUT" if payee == "CASH" else "PIX"}
            self.scam["lines"].append(hop)
            self.scam["root"] = self.scam["root"] or e2e
            self.bus.publish("scam", hop)
        proc.wait()
        self.scam["running"] = False
        if proc.returncode:
            self.scam["error"] = "\n".join(out[-5:]) or f"simulator exited with {proc.returncode}"
        self.bus.publish("story", {"scam": self.scam})

    def report(self) -> dict:
        """The victim reports the scam in Aurora's app; DICT sees the recovery once CDC delivers it."""
        proc = self._sim("report")
        out, _ = proc.communicate(timeout=60)
        m = REPORT_LINE.search(out or "")
        if proc.returncode or not m:
            raise RuntimeError((out or "").strip() or "the simulator's report failed")
        rid = m.group(1)
        self.engine.wait_for_recovery(rid, timeout=self.engine.s.cdc_timeout_s)
        self.recovery_id = rid
        case = self.engine.case(rid)
        self.bus.publish("story", {"recovery_id": rid})
        return case.dict()

    def reset(self) -> dict:
        with self.lock:
            self.scam = None
            self.recovery_id = None
            self.engine.sql.log.clear()   # a new run starts with an empty SQL panel
        self.bus.publish("story", {"reset": True})
        return self.state()

    def shutdown(self) -> None:
        self._stop_traffic()


class Ticker(threading.Thread):
    """Streams the newest CDC records (both topics) to the bus, read through Redpanda SQL.

    Rows come in by their Kafka record timestamp. Each poll looks a few seconds back, since a
    partition can make an older record visible after a newer one in another partition, and
    drops what it has already sent by (topic, partition, offset).
    """

    LOOKBACK = timedelta(seconds=4)

    def __init__(self, settings: Settings, bus: Bus, interval: float = 1.0, retention_s: int = 3600):
        super().__init__(daemon=True, name="cdc-ticker")
        self.sql = RedpandaSQL(settings)
        self.bus, self.interval, self.retention_s = bus, interval, retention_s
        self.stop = threading.Event()
        self.seen: dict[tuple, datetime] = {}
        self.last_stats = 0.0

    def run(self) -> None:
        wm = datetime.now(timezone.utc) - timedelta(seconds=20)
        backoff = self.interval
        while not self.stop.wait(backoff):
            try:
                wm = self._poll(wm)
                if time.time() - self.last_stats > 15:
                    self._stats()
                backoff = self.interval
            except Exception as e:  # noqa: BLE001 - keep polling through dropped connections
                log.warning("ticker: %s", e)
                self.bus.publish("ticker_error", {"error": str(e).splitlines()[0]})
                backoff = min(30, backoff * 2)

    def _poll(self, wm: datetime) -> datetime:
        since = wm - self.LOOKBACK
        meta = '(redpanda)."timestamp" AS ts, (redpanda)."partition" AS p, (redpanda)."offset" AS o'
        ledger = self.sql.query("", f"""
            SELECT ispb, institution, cdc_op, end_to_end_id, account_id, direction, amount_cents,
                   counterparty_acct, entry_type, recovery_id, {meta}
            FROM {self.sql.ledger}
            WHERE (redpanda)."timestamp" >= %s
            ORDER BY (redpanda)."timestamp" LIMIT 400""", [since], log=False)
        med = self.sql.query("", f"""
            SELECT ispb, institution, cdc_op, source_table, recovery_id, status, ni_id, account_id,
                   blocked_cents, infraction_amount_cents, recovered_cents, contested_cents, {meta}
            FROM {self.sql.med_events}
            WHERE (redpanda)."timestamp" >= %s
            ORDER BY (redpanda)."timestamp" LIMIT 400""", [since], log=False)
        new = []
        for topic, rows in (("pix_ledger", ledger), ("med_events", med)):
            for r in rows:
                k = (topic, r["p"], r["o"])
                if k in self.seen:
                    continue
                self.seen[k] = r["ts"]
                r["topic"] = topic
                r["table"] = "ledger_entries" if topic == "pix_ledger" else r["source_table"]
                new.append(r)
        new.sort(key=lambda r: r["ts"])
        for r in new:
            self.bus.publish("cdc", {k: v for k, v in r.items() if v is not None})
        if new:
            wm = max(wm, new[-1]["ts"])
        cutoff = wm - self.LOOKBACK * 3
        self.seen = {k: t for k, t in self.seen.items() if t >= cutoff}
        return wm

    def _stats(self) -> None:
        """Rows per topic, and how many are older than retention: those only Iceberg still has."""
        self.last_stats = time.time()
        out = {}
        for name, table in (("pix_ledger", self.sql.ledger), ("med_events", self.sql.med_events)):
            r = self.sql.query("", f"""
                SELECT COUNT(*) AS total,
                       SUM(CASE WHEN (redpanda)."timestamp" < NOW() - INTERVAL '{self.retention_s} seconds'
                                THEN 1 ELSE 0 END) AS iceberg_only
                FROM {table}""", log=False)[0]
            out[name] = {"total": r["total"], "iceberg_only": r["iceberg_only"] or 0}
        out["retention_s"] = self.retention_s
        self.bus.publish("stats", out)
        self.stats = out


def stream_queries(engine: Engine, bus: Bus) -> None:
    """Every Redpanda SQL statement the engine runs goes to the UI's query inspector."""
    def on_record(q: QueryRecord) -> None:
        bus.publish("query", q.dict())
    engine.sql.on_record = on_record


def victim_view(sql: RedpandaSQL, account: str = VICTIM) -> dict:
    """What the victim's banking app shows: the derived balance and the latest entries."""
    bal = sql.query("", f"""
        SELECT COALESCE(SUM(CASE WHEN direction = 'CREDIT' THEN amount_cents ELSE -amount_cents END), 0) AS balance
        FROM {sql.ledger} WHERE ispb = '11111111' AND account_id = %s""", [account], log=False)[0]["balance"]
    recent = sql.query("", f"""
        SELECT end_to_end_id, direction, amount_cents, counterparty_acct, entry_type, recovery_id, occurred_at
        FROM {sql.ledger} WHERE ispb = '11111111' AND account_id = %s
        ORDER BY occurred_at DESC LIMIT 6""", [account], log=False)
    return {"account": account, "balance": int(bal), "recent": recent}


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")
