"""The recovery engine: plays DICT through the MED 2.0 stages for one funds recovery.

Reads go through Redpanda SQL; actions go to the banks' Postgres (psps.py); every action is
confirmed when CDC brings it back into med_events or pix_ledger. Stages and rules:
design/pix-med2-demo.md sections 2 and 5.
"""

from __future__ import annotations

import threading
import time
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone

from . import psps
from .config import Settings
from .priority import Score, prioritize
from .rpsql import RedpandaSQL
from .trace import Trace, TraceParams, run_trace

STAGES = ["Instauração", "Rastreio", "Priorização", "Bloqueio", "Análise", "Devolução", "Conclusão"]


class StageError(Exception):
    pass


@dataclass
class NI:
    """An infraction notification sent to the PSP that received traced money."""
    ni_id: str
    ispb: str
    account_id: str
    node: str
    e2e: str                 # the traced transaction that brought the money in
    priority: int
    amount: int              # InfractionAmount: what DICT asks the PSP to block
    blocked: int = 0         # held now (0 once released)
    blocked_at_block: int = 0  # what the PSP blocked at Bloqueio
    status: str = "RECEIVED"
    decision: str = ""       # AGREED or DISAGREED at Análise; kept after Conclusão closes the NI
    refunded: int = 0
    refund_e2e: str = ""
    connected: bool = True   # every NI on its path from the root was accepted
    cdc_ms: float | None = None


@dataclass
class Case:
    recovery_id: str
    root_e2e_id: str
    victim_account: str
    contested: int
    status: str
    stage: str = "Instauração"
    trace: Trace | None = None
    scores: list[Score] = field(default_factory=list)
    nis: dict[str, NI] = field(default_factory=dict)      # node key -> NI
    events: list[dict] = field(default_factory=list)
    lock: threading.Lock = field(default_factory=threading.Lock, repr=False)

    def log(self, stage: str, text: str, **data) -> None:
        self.stage = stage
        self.events.append({"at": _now(), "stage": stage, "text": text} | data)

    @property
    def recovered(self) -> int:
        return sum(n.refunded for n in self.nis.values())

    def summary(self) -> dict:
        root = self.nis.get(self.trace.root_receiver.key) if self.trace else None
        prioritized = {s.key for s in self.scores if s.prioritized}
        lost_cash = sum(n.taint_in for n in self.trace.nodes.values() if n.kind == "cash_out") if self.trace else 0
        lost_skipped = sum(s.taint_in for s in self.scores if not s.prioritized)
        return {
            "contested": self.contested,
            "blocked": sum(n.blocked_at_block for n in self.nis.values()),
            "recovered": self.recovered,
            "recovered_pct": round(100 * self.recovered / self.contested, 1) if self.contested else 0,
            # MED 1.0 could only block and return at the root's receiver.
            "med1": root.blocked if root else 0,
            "med1_pct": round(100 * root.blocked / self.contested, 1) if root and self.contested else 0,
            "lost_cash_out": lost_cash,
            "not_prioritized": lost_skipped,
            "accounts_traced": len([n for n in (self.trace.nodes.values() if self.trace else []) if n.kind == "account"]),
            "nis": len(self.nis),
            "prioritized": len(prioritized),
        }

    def dict(self) -> dict:
        return {
            "recovery_id": self.recovery_id, "root_e2e_id": self.root_e2e_id,
            "victim_account": self.victim_account, "contested": self.contested,
            "status": self.status, "stage": self.stage,
            "trace": self.trace.dict() if self.trace else None,
            "scores": [s.dict() for s in self.scores],
            "nis": [asdict(n) for n in self.nis.values()],
            "events": self.events, "summary": self.summary(),
        }


class Engine:
    def __init__(self, settings: Settings | None = None):
        self.s = settings or Settings.load()
        self.sql = RedpandaSQL(self.s)
        self.cases: dict[str, Case] = {}

    # ------------------------------------------------------------------ Instauração

    def recoveries(self) -> list[dict]:
        """Funds recoveries as DICT sees them: through CDC, from the payer PSPs' tables."""
        self.sql.stage = "Instauração"
        rows = self.sql.query("Funds recoveries opened by payer PSPs", f"""
            SELECT recovery_id, root_e2e_id, victim_account, contested_cents, reason, status,
                   recovered_cents, updated_at, ispb, institution
            FROM {self.sql.med_events}
            WHERE source_table = 'funds_recoveries'""")
        latest: dict[str, dict] = {}
        for r in rows:
            if r["recovery_id"] not in latest or r["updated_at"] > latest[r["recovery_id"]]["updated_at"]:
                latest[r["recovery_id"]] = r
        return sorted(latest.values(), key=lambda r: r["updated_at"], reverse=True)

    def wait_for_recovery(self, recovery_id: str | None = None, timeout: float = 60) -> dict:
        """The newest OPEN recovery (or the given one), once CDC has delivered it."""
        deadline = time.time() + timeout
        while True:
            recs = [r for r in self.recoveries() if (r["recovery_id"] == recovery_id if recovery_id else r["status"] == "OPEN")]
            if recs:
                return recs[0]
            if time.time() > deadline:
                raise StageError(f"no {'recovery ' + recovery_id if recovery_id else 'OPEN recovery'} "
                                 "in med_events yet (did `make report` run?)")
            time.sleep(2)

    def case(self, recovery_id: str) -> Case:
        if recovery_id not in self.cases:
            r = self.wait_for_recovery(recovery_id, timeout=0)
            c = self.cases[recovery_id] = Case(recovery_id, r["root_e2e_id"], r["victim_account"],
                                               r["contested_cents"], r["status"])
            c.log("Instauração", f"{r['institution']} opened {recovery_id} on root {r['root_e2e_id']} "
                                 f"for {_brl(c.contested)}", institution=r["institution"])
        return self.cases[recovery_id]

    # ------------------------------------------------------------------ Rastreio

    def trace(self, recovery_id: str, params: TraceParams | None = None) -> Case:
        c = self.case(recovery_id)
        with c.lock:
            self.sql.stage = "Rastreio"
            started = len(self.sql.log)
            c.trace = run_trace(self.sql, c.root_e2e_id, c.contested, params or TraceParams())
            c.scores, c.nis = [], {}
            accounts = [n for n in c.trace.nodes.values() if n.kind == "account"]
            c.log("Rastreio", f"traced {len(c.trace.edges)} transactions across {len(accounts)} accounts "
                              f"in {c.trace.rounds} hops ({len(self.sql.log) - started} queries)")
            self._status(c, "TRACED")
        return c

    # ------------------------------------------------------------------ Priorização

    def prioritize(self, recovery_id: str) -> Case:
        c = self._need(recovery_id, "trace")
        with c.lock:
            self.sql.stage = "Priorização"
            c.scores = prioritize(self.sql, c.recovery_id, c.trace)
            chosen = [s for s in c.scores if s.prioritized]
            c.log("Priorização", f"{len(chosen)} of {len(c.scores)} accounts prioritized for an NI")
        return c

    # ------------------------------------------------------------------ Bloqueio

    def block(self, recovery_id: str) -> Case:
        c = self._need(recovery_id, "scores")
        with c.lock:
            self.sql.stage = "Bloqueio"
            t = c.trace
            requested: dict[str, int] = {t.edges[0].src: c.contested}
            # NIs leaving a node never ask for more than was requested at that node (BCB rule).
            for e in sorted((e for e in t.edges if e.taint > 0), key=lambda e: e.hop):
                if e.state == "cash_out":
                    continue
                parent = requested.get(e.src, t.nodes[e.src].taint_in)
                requested[e.dst] = requested.get(e.dst, 0) + min(e.taint, parent)

            self._status(c, "BLOCKING")
            suffix = c.recovery_id.rsplit("-", 1)[-1]
            for s in (s for s in c.scores if s.prioritized):
                inbound = t.inbound(s.key)
                ni = NI(ni_id=f"NI-{suffix}-{s.priority:02d}", ispb=s.ispb, account_id=s.account_id, node=s.key,
                        e2e=inbound[0].e2e, priority=s.priority, amount=min(requested.get(s.key, s.taint_in), c.contested))
                ni.blocked = psps.receive_and_block(self.s, ni.ni_id, c.recovery_id, ni.ispb, ni.account_id,
                                                    ni.e2e, ni.priority, ni.amount)
                ni.status, ni.blocked_at_block = "BLOCKED", ni.blocked
                c.nis[s.key] = ni
            ms = self._confirm(c, {n.ni_id: "BLOCKED" for n in c.nis.values()}, "Blocks confirmed via CDC")
            for n in c.nis.values():
                n.cdc_ms = ms
            c.log("Bloqueio", f"{len(c.nis)} NIs sent; {_brl(sum(n.blocked for n in c.nis.values()))} blocked, "
                              f"confirmed via CDC in {ms / 1000:.1f} s")
            self._status(c, "ANALYSIS")
        return c

    # ------------------------------------------------------------------ Análise

    def analysis(self, recovery_id: str, reject: set[str] | None = None) -> Case:
        """Each receiving PSP decides. `reject` holds account IDs or NI IDs to disagree with."""
        c = self._need(recovery_id, "nis")
        reject = reject or set()
        with c.lock:
            self.sql.stage = "Análise"
            for ni in c.nis.values():
                agree = ni.account_id not in reject and ni.ni_id not in reject
                psps.decide(self.s, ni.ispb, ni.ni_id, agree)
                ni.status = ni.decision = "AGREED" if agree else "DISAGREED"
                if not agree:
                    ni.blocked = 0
            ms = self._confirm(c, {n.ni_id: n.status for n in c.nis.values()}, "Decisions confirmed via CDC")
            self._connect_branches(c)
            off = [n.account_id for n in c.nis.values() if not n.connected]
            c.log("Análise", f"{sum(n.status == 'AGREED' for n in c.nis.values())} agreed, "
                             f"{sum(n.status == 'DISAGREED' for n in c.nis.values())} disagreed"
                             + (f"; disconnected from the root: {', '.join(off)}" if off else "")
                             + f" (CDC {ms / 1000:.1f} s)")
        return c

    def _connect_branches(self, c: Case) -> None:
        """Only accounts reachable from the root through accepted NIs can be refunded."""
        t = c.trace
        root_ni = c.nis.get(t.root_receiver.key)
        ok = {t.root_receiver.key} if root_ni and root_ni.status == "AGREED" else set()
        changed = True
        while changed:
            changed = False
            for e in t.edges:
                ni = c.nis.get(e.dst)
                if e.src in ok and e.dst not in ok and ni and ni.status == "AGREED":
                    ok.add(e.dst)
                    changed = True
        for key, ni in c.nis.items():
            ni.connected = key in ok

    # ------------------------------------------------------------------ Devolução + Conclusão

    def refund(self, recovery_id: str) -> Case:
        c = self._need(recovery_id, "nis")
        with c.lock:
            if any(n.status in ("RECEIVED", "BLOCKED") for n in c.nis.values()):
                raise StageError("analysis isn't finished: some NIs have no decision yet")
            self.sql.stage = "Devolução"
            root = c.trace.root_receiver.key
            # Sequential: the root's receiver first, then by priority, each capped at what's still owed.
            order = sorted(c.nis.values(), key=lambda n: (n.node != root, n.priority))
            owed = c.contested - c.recovered
            for ni in order:
                if ni.status != "AGREED" or not ni.connected or ni.refunded or owed <= 0:
                    continue
                amount = min(ni.blocked, owed)
                if amount <= 0:
                    continue
                ni.refund_e2e = psps.refund(self.s, ni.ispb, ni.ni_id, ni.account_id, c.victim_account,
                                            amount, c.recovery_id, is_root=ni.node == root)
                ni.refunded, ni.status = amount, "CLOSED"
                owed -= amount
                self._status(c, "REFUNDING", c.recovered)
                c.log("Devolução", f"{ni.account_id} returned {_brl(amount)} "
                                   f"({'pacs.004' if ni.node == root else 'pacs.008'}) {ni.refund_e2e}")
            ms, landed = self._confirm_refunds(c)
            c.log("Devolução", f"{_brl(landed)} back in {c.victim_account}, confirmed via CDC in {ms / 1000:.1f} s")

            self.sql.stage = "Conclusão"
            for ni in c.nis.values():
                if ni.status != "CLOSED":
                    psps.release(self.s, ni.ispb, ni.ni_id)
                    ni.status, ni.blocked = "CLOSED", 0
            self._status(c, "CLOSED", c.recovered)
            s = c.summary()
            c.log("Conclusão", f"recovered {_brl(s['recovered'])} of {_brl(s['contested'])} "
                               f"({s['recovered_pct']}%); MED 1.0 would have recovered {_brl(s['med1'])} "
                               f"({s['med1_pct']}%)")
        return c

    # ------------------------------------------------------------------ everything

    def run(self, recovery_id: str, params: TraceParams | None = None, reject: set[str] | None = None) -> Case:
        self.trace(recovery_id, params)
        self.prioritize(recovery_id)
        self.block(recovery_id)
        self.analysis(recovery_id, reject)
        return self.refund(recovery_id)

    # ------------------------------------------------------------------ helpers

    def _need(self, recovery_id: str, what: str) -> Case:
        c = self.case(recovery_id)
        missing = {"trace": c.trace is None, "scores": not c.scores, "nis": not c.nis}[what]
        if missing:
            step = {"trace": "trace", "scores": "prioritize", "nis": "block"}[what]
            raise StageError(f"run the {step} step first")
        return c

    def _status(self, c: Case, status: str, recovered: int | None = None) -> None:
        psps.update_recovery(self.s, c.recovery_id, status, recovered)
        c.status = status

    def _confirm(self, c: Case, expected: dict[str, str], title: str) -> float:
        """Wait until med_events shows every NI in its expected state; return the wait in ms."""
        started = time.perf_counter()
        sql = f"""
            SELECT ni_id, status, blocked_cents, updated_at
            FROM {self.sql.med_events}
            WHERE source_table = 'infraction_reports' AND recovery_id = %s"""
        deadline = time.time() + self.s.cdc_timeout_s
        while True:
            rows = self.sql.query(title, sql, [c.recovery_id], log=False)
            latest: dict[str, dict] = {}
            for r in rows:
                if r["ni_id"] not in latest or r["updated_at"] >= latest[r["ni_id"]]["updated_at"]:
                    latest[r["ni_id"]] = r
            if all(latest.get(k, {}).get("status") == v for k, v in expected.items()):
                ms = (time.perf_counter() - started) * 1000
                self.sql.query(title, sql, [c.recovery_id])   # once more, for the inspector
                return ms
            if time.time() > deadline:
                missing = [k for k, v in expected.items() if latest.get(k, {}).get("status") != v]
                raise StageError(f"CDC hasn't delivered {', '.join(missing)} after {self.s.cdc_timeout_s:.0f} s; "
                                 "is every bank's pipeline running?")
            time.sleep(0.5)

    def _confirm_refunds(self, c: Case) -> tuple[float, int]:
        started = time.perf_counter()
        sql = f"""
            SELECT COALESCE(SUM(amount_cents), 0) AS refunded_cents
            FROM {self.sql.ledger}
            WHERE recovery_id = %s AND direction = 'CREDIT' AND entry_type = 'MED_REFUND'
              AND account_id = %s"""
        deadline = time.time() + self.s.cdc_timeout_s
        while True:
            landed = int(self.sql.query("Refunds landed in the victim's account", sql,
                                        [c.recovery_id, c.victim_account], log=False)[0]["refunded_cents"])
            if landed >= c.recovered:
                ms = (time.perf_counter() - started) * 1000
                self.sql.query("Refunds landed in the victim's account", sql, [c.recovery_id, c.victim_account])
                return ms, landed
            if time.time() > deadline:
                raise StageError(f"only {_brl(landed)} of {_brl(c.recovered)} in refunds visible after "
                                 f"{self.s.cdc_timeout_s:.0f} s; is Aurora's pipeline running?")
            time.sleep(0.5)


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def _brl(cents: int) -> str:
    return f"R$ {cents / 100:,.2f}".replace(",", "X").replace(".", ",").replace("X", ".")
